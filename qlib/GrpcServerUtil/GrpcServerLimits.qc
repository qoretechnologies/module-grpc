# -*- mode: qore; indent-tabs-mode: nil -*-
#! @file GrpcServerLimits.qc the limits of the memory that the calls of a gRPC server use together

/*  GrpcServerLimits.qc Copyright 2026 Qore Technologies, s.r.o.

    Permission is hereby granted, free of charge, to any person obtaining a
    copy of this software and associated documentation files (the "Software"),
    to deal in the Software without restriction, including without limitation
    the rights to use, copy, modify, merge, publish, distribute, sublicense,
    and/or sell copies of the Software, and to permit persons to whom the
    Software is furnished to do so, subject to the following conditions:

    The above copyright notice and this permission notice shall be included in
    all copies or substantial portions of the Software.

    THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
    IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
    FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
    AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
    LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
    FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER
    DEALINGS IN THE SOFTWARE.
*/


public namespace Grpc {

#! The memory that the request messages of all calls of a server may use together (module-internal)
class GrpcServerMemory {
    public {
        #! The estimated memory for one decoded value
        /** Measured with messages of many small values and of many small records: 180 to 370 bytes for each value;
            types with long field names need the most
        */
        const ValueSize = 400;

        #! The number of times that the data of a message is in memory when it was decoded
        /** The data received, the message for the decoder, and the strings of the decoded message */
        const DataCopies = 3;
    }

    private:internal {
        #! The maximum number of bytes; <= 0 means no limit
        int max;

        #! The number of bytes in use
        int used = 0;

        Mutex lck();
    }

    constructor(int max) {
        self.max = max;
    }

    #! Changes the number of bytes in use
    /** @throw GRPC-RESOURCE-EXHAUSTED the limit would be exceeded; nothing is changed
    */
    change(int bytes) {
        AutoLock al(lck);
        if (bytes > 0 && max > 0 && used + bytes > max) {
            throw "GRPC-RESOURCE-EXHAUSTED", "the requests that the server is processing use the maximum amount of "
                "memory; try again later";
        }
        used += bytes;
    }

    #! Returns the number of bytes in use
    int getUsed() {
        AutoLock al(lck);
        return used;
    }
}

#! The part of the server's memory that one call uses (module-internal)
/** Used by the call's handler thread; a handler can also read its stream in another thread, so changes are made under
    a lock
*/
class GrpcCallMemory {
    private:internal {
        GrpcServerMemory server;
        int used = 0;
        bool closed = False;
        Mutex lck();
    }

    constructor(GrpcServerMemory server) {
        self.server = server;
    }

    destructor() {
        close();
    }

    #! Sets the number of bytes that the call uses
    /** @throw GRPC-RESOURCE-EXHAUSTED the limit of the server would be exceeded; nothing is changed
    */
    set(int bytes) {
        AutoLock al(lck);
        if (!closed && bytes != used) {
            server.change(bytes - used);
            used = bytes;
        }
    }

    #! Ends the use of memory by the call
    close() {
        AutoLock al(lck);
        if (!closed) {
            closed = True;
            server.change(-used);
            used = 0;
        }
    }
}

#! Checks and decodes the messages of a type (module-internal)
class GrpcMessageDecoder {
    public {
        #! The maximum depth of nested messages, the message itself included
        const MaxDepth = 100;
    }

    private:internal {
        ProtobufSchema schema;
        string type;
        GrpcMessageLimit limit;
    }

    #! Creates the decoder
    /** @param schema the schema with the type
        @param type the message type
        @param limit the limit for the messages of the schema
    */
    constructor(ProtobufSchema schema, string type, GrpcMessageLimit limit) {
        self.schema = schema;
        # the full name
        self.type = schema.messageSchema(type).name;
        self.limit = limit;
    }

    #! Decodes a message
    /** @param data the message without its frame header
        @param memory the memory of the call; it is set to that of the message and \a other
        @param other the number of other bytes that the call holds

        @throw GRPC-RESOURCE-EXHAUSTED the message has too many values or is nested too deeply, or the server has no
        memory for it
        @throw GRPC-INVALID-ARGUMENT the data is not a valid message of the type
    */
    hash<auto> decode(binary data, *GrpcCallMemory memory, int other = 0) {
        int values = limit.check(type, data);
        if (memory) {
            memory.set(other + data.size() * GrpcServerMemory::DataCopies + values * GrpcServerMemory::ValueSize);
        }
        try {
            return schema.decode(type, data);
        } catch (hash<ExceptionInfo> ex) {
            throw "GRPC-INVALID-ARGUMENT", sprintf("the request message is not a valid %s message: %s", type,
                ex.desc);
        }
    }
}

} # namespace Grpc
