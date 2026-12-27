# -*- mode: qore; indent-tabs-mode: nil -*-
#! @file GrpcServerStream.qc gRPC server-side stream handle

/*  GrpcServerStream.qc Copyright 2026 Qore Technologies, s.r.o.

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

#! Server-side gRPC stream handle for streaming RPC patterns
/** Provides gRPC-framed message reading and writing on the server side.
    Used for server-streaming, client-streaming, and bidirectional-streaming
    handler implementations.

    For client-streaming, the request body is pre-parsed into a list of
    decoded messages that are returned one at a time via read().

    For server-streaming, write() encodes and sends gRPC-framed messages.

    @par Example (server-streaming handler):
    @code{.py}
server.registerHandler("MyService", "ServerStream",
    sub(hash<auto> request, GrpcServerStream stream, hash<string, string> metadata) {
        for (int i = 0; i < 5; ++i) {
            stream.write({"message": sprintf("msg %d", i), "status": i});
        }
    });
    @endcode

    @par Example (client-streaming handler):
    @code{.py}
server.registerHandler("MyService", "ClientStream",
    hash<auto> sub(GrpcServerStream stream, hash<string, string> metadata) {
        list<string> names;
        while (exists (*hash<auto> msg = stream.read())) {
            names += msg.name;
        }
        return {"message": names.join(", "), "status": 0};
    });
    @endcode
*/
public class GrpcServerStream {
    private {
        #! Async-mode write handle (the only outbound transport)
        /** Set by both public constructors.  All writes — @ref write(),
            @ref ensureHeadersSent(), @ref sendInitialMetadata() — route
            through this handle's @c *Async Socket methods so handler threads
            never hold @c my_socket_priv::m for HTTP/2 operations.

            Optional only so that the private no-arg constructor can be used
            by proxy/remote subclasses that override @ref read() / @ref write()
            and never touch the HTTP/2 transport directly.
        */
        *AsyncSocketIo::AsyncHttp2ServerStream m_async_stream;
        #! Protobuf schema for encoding/decoding
        ProtobufSchema m_schema;
        #! Message type for encoding outgoing messages
        string m_output_type;
        #! Message type for decoding incoming messages
        string m_input_type;
        #! Client metadata from the request
        hash<string, string> m_metadata;
        #! Pre-parsed messages for client-streaming (buffered mode)
        list<hash<auto>> m_messages = ();
        #! Current read position in pre-parsed messages
        int m_read_pos = 0;
        #! Whether initial metadata (response headers) have been sent
        bool m_headers_sent = False;
        #! Custom trailing metadata set by the handler
        hash<string, string> m_trailing_metadata();
        #! Read buffer for accumulating partial gRPC frames (live+async mode)
        GrpcFrameBuffer m_read_buf();

        #! Inbound @ref Qore::Thread::Queue "Queue" for live+async mode (client-streaming / bidi)
        /** When set, @ref read() pulls binary DATA chunks from this Queue
            (populated by the HttpServerAsyncIo I/O thread via
            @c header_info.register_body_queue) and parses gRPC frames from the
            accumulated buffer.  A @c NOTHING sentinel on the Queue signals
            END_STREAM.
        */
        *Queue m_async_inbound_queue;

        #! True after END_STREAM has been observed on @ref m_async_inbound_queue
        bool m_async_reads_done = False;

        #! Checks and decodes the received messages, if the server sets it
        *GrpcMessageDecoder m_decoder;

        #! The memory of the call, if the server sets it
        *GrpcCallMemory m_memory;

        #! The deadline of the call, if the server sets it
        *date m_deadline;
    }

    #! Create a server stream backed by an async HTTP/2 stream handle
    /** Used by @ref GrpcServerAsync for server-streaming and unary dispatch
        (pre-parsed request body, async-only response writes via the @c *Async
        Socket methods).  The @a messages argument is typically a single-element
        list for server-streaming (one request, many responses) or the full
        decoded client-stream buffer for client-streaming / bidi when the body
        is drained before the handler runs.

        Writes (@ref write(), @ref ensureHeadersSent(), @ref sendInitialMetadata())
        all route through @a async_stream; no handler-thread @c priv->m hold on
        HTTP/2 operations.

        @param async_stream the @ref AsyncSocketIo::AsyncHttp2ServerStream
        "AsyncHttp2ServerStream" handle driving response I/O
        @param schema the protobuf schema
        @param input_type the message type for incoming (client) messages
        @param output_type the message type for outgoing (server) messages
        @param metadata the client's request metadata
        @param messages pre-parsed list of client messages
    */
    constructor(AsyncSocketIo::AsyncHttp2ServerStream async_stream,
            ProtobufSchema schema, string input_type, string output_type,
            hash<string, string> metadata, list<hash<auto>> messages = ()) {
        m_async_stream = async_stream;
        m_schema = schema;
        m_input_type = input_type;
        m_output_type = output_type;
        m_metadata = metadata;
        m_messages = messages;
    }

    #! Create a live+async server stream for interactive bidi / client-streaming
    /** Unlike the buffered-mode constructor above (which is handed a pre-parsed
        list of client messages and is suitable for request patterns where the
        full body has been drained before the handler runs), this constructor
        wires @ref read() to pull binary DATA chunks from @a inbound_queue in
        real time and parse gRPC frames incrementally — the handler can
        interleave reads and writes and observe each client message as it
        arrives on the wire.

        @a inbound_queue must be the Queue registered via
        @c HttpConnectionInfo.header_info.register_body_queue; the I/O thread
        pushes one @ref binary per DATA frame and a @c NOTHING sentinel at
        END_STREAM.

        @param async_stream the write-side handle
        @param inbound_queue the Queue populated by the I/O thread with inbound
        DATA payloads
        @param schema the protobuf schema
        @param input_type the message type for decoding incoming messages
        @param output_type the message type for encoding outgoing messages
        @param metadata the client's request metadata
        @param max_message_size the maximum size in bytes of a received message, as declared by its gRPC frame;
        <= 0 means no limit
    */
    constructor(AsyncSocketIo::AsyncHttp2ServerStream async_stream,
            Queue inbound_queue, ProtobufSchema schema,
            string input_type, string output_type,
            hash<string, string> metadata, int max_message_size = 0) {
        m_async_stream = async_stream;
        m_async_inbound_queue = inbound_queue;
        m_read_buf = new GrpcFrameBuffer(max_message_size);
        m_schema = schema;
        m_input_type = input_type;
        m_output_type = output_type;
        m_metadata = metadata;
    }

    #! Sets the limits of the server for the received messages (module-internal)
    setLimits(GrpcMessageDecoder decoder, GrpcCallMemory memory, *date deadline) {
        m_decoder = decoder;
        m_memory = memory;
        m_deadline = deadline;
    }

    #! Constructor for proxy/remote stream implementations
    /** Subclasses override @ref read() and @ref write() to relay stream data
        over a transport layer (e.g., ZeroMQ) instead of using the HTTP/2
        async stream directly.
    */
    private constructor() {
    }

    #! Read the next client message
    /** For client-streaming and bidirectional-streaming handlers.

        When the stream was constructed with a pre-parsed @c messages list,
        returns the messages one at a time.  When constructed with an
        @c inbound_queue, blocks until a complete gRPC frame arrives from the
        HTTP/2 stream, the stream completes (END_STREAM), or the timeout
        expires.

        @param timeout read timeout (default 30s); only used in live+async mode

        @return the next decoded message hash, or NOTHING when all messages
        have been read (buffered mode) or on timeout/end-of-stream (live+async
        mode).  Note that a valid protobuf message without fields (such as
        `google.protobuf.Empty`) or with all fields in unset `oneof` groups
        decodes to an empty hash (`{}`), which is false in Qore; callers must
        test the return value with `exists` (e.g.
        `while (exists (*hash<auto> msg = stream.read()))`) rather than
        truthiness

        @throw HTTP-BODY-TOO-LARGE the request data buffered for the stream exceeded the request body size limit of
        the HTTP/2 listener; the rest of the request is discarded
        @throw GRPC-RESOURCE-EXHAUSTED a received message exceeds the maximum message size or number of values, or
        the server has no memory for it; the rest of the request is discarded
        @throw GRPC-INVALID-ARGUMENT a received message is not valid; the rest of the request is discarded
        @throw GRPC-UNIMPLEMENTED a received message is compressed; the rest of the request is discarded
        @throw GRPC-DEADLINE-EXCEEDED the deadline of the call has passed; the rest of the request is discarded, also
        messages that arrived but were not read yet, except those in the data that was already taken for an earlier
        message

        @note an exception raised by this method that the handler does not catch is returned to the client as
        the call's status; the first two exceptions above as \c RESOURCE_EXHAUSTED
    */
    *hash<auto> read(*timeout timeout) {
        if (!exists m_async_inbound_queue) {
            # Buffered mode: pre-parsed messages
            if (m_read_pos >= m_messages.size()) {
                return NOTHING;
            }
            return m_messages[m_read_pos++];
        }

        if (!timeout) {
            timeout = 30s;
        }
        date end = now_us() + milliseconds(timeout);
        # the client no longer waits for the call after its deadline
        bool ends_call = m_deadline && m_deadline <= end;
        if (ends_call) {
            end = m_deadline;
        }

        # the handler is done with the previous message
        if (m_memory) {
            m_memory.set(m_read_buf.size());
        }

        # Live+async: pull binary DATA chunks from the Queue that the
        # HttpServerAsyncIo I/O thread populates, parse gRPC frames
        # incrementally.  A NOTHING sentinel on the Queue signals END_STREAM.
        while (True) {
            *hash<auto> msg = tryParseFrame();
            if (exists msg) {
                return msg;
            }
            if (m_async_reads_done) {
                # drained + sentinel already seen — nothing more coming
                return NOTHING;
            }
            # rounded up, so that no read ends before the deadline of the call
            int remaining_ms = ((end - now_us()).durationMicroseconds() + 999) / 1000;
            if (remaining_ms <= 0) {
                if (ends_call) {
                    endReads("GRPC-DEADLINE-EXCEEDED", "deadline exceeded");
                    throw "GRPC-DEADLINE-EXCEEDED", "deadline exceeded";
                }
                return NOTHING;  # timeout waiting for next chunk
            }
            try {
                auto v = m_async_inbound_queue.get(milliseconds(remaining_ms));
                if (v instanceof binary) {
                    if (m_memory) {
                        try {
                            m_memory.set(m_read_buf.size() + v.size());
                        } catch (hash<ExceptionInfo> ex) {
                            endReads(ex.err, ex.desc);
                            rethrow;
                        }
                    }
                    m_read_buf.add(v);
                } else if (v.typeCode() == NT_HASH) {
                    # the request exceeded the body size limit of the listener (HTTP-BODY-TOO-LARGE); the data
                    # received is incomplete, so no further message is returned
                    m_async_reads_done = True;
                    m_read_buf.clear();
                    throw v.err, v.desc;
                } else {
                    # NOTHING sentinel → END_STREAM observed by I/O thread.
                    # Try one final parse for a complete frame that arrived
                    # in the same batch as END_STREAM.  If the buffer has
                    # partial data, it's unrecoverable (sender closed
                    # mid-frame); discard to prevent infinite loop.
                    m_async_reads_done = True;
                    *hash<auto> final_msg = tryParseFrame();
                    if (!exists final_msg) {
                        m_read_buf.clear();
                    }
                    return final_msg;
                }
            } catch (hash<ExceptionInfo> ex) {
                if (ex.err == "QUEUE-TIMEOUT") {
                    continue;
                }
                rethrow;
            }
        }
    }

    #! Check if all client messages have been read
    /** @return True if all messages have been consumed

        In buffered mode, returns True when all pre-parsed messages have been
        returned by read().  In live+async mode, returns True when END_STREAM
        has been received and there is no more buffered data to parse.
    */
    bool readsDone() {
        if (!exists m_async_inbound_queue) {
            return m_read_pos >= m_messages.size();
        }
        # Live+async: done when I/O thread pushed the NOTHING sentinel
        # and the buffer has no complete frame left.
        if (!m_async_reads_done) {
            return False;
        }
        return !m_read_buf.hasFrame();
    }

    #! Write a response message
    /** For server-streaming and bidirectional-streaming handlers.
        Encodes and sends a gRPC-framed protobuf message via the
        @ref AsyncSocketIo::AsyncHttp2ServerStream "AsyncHttp2ServerStream"
        handle.  The I/O thread flushes the DATA frame asynchronously — no
        handler-thread H2 session lock acquisition.

        @param message the message data as a Qore hash
    */
    write(hash<auto> message) {
        ensureHeadersSent();
        binary encoded = m_schema.encode(m_output_type, message);
        binary framed = GrpcHelper::frameMessage(encoded);
        m_async_stream.sendData(framed, False);
    }

    #! Try to parse a complete gRPC frame from the read buffer (live mode)
    private *hash<auto> tryParseFrame() {
        try {
            if (m_read_buf.nextCompressed()) {
                throw "GRPC-UNIMPLEMENTED", "compressed messages are not supported";
            }
            *binary msg_data = m_read_buf.takeFrame();
            if (!exists msg_data) {
                return NOTHING;
            }
            return m_decoder
                ? m_decoder.decode(msg_data, m_memory, m_read_buf.size())
                : m_schema.decode(m_input_type, msg_data);
        } catch (hash<ExceptionInfo> ex) {
            endReads(ex.err, ex.desc);
            rethrow;
        }
    }

    #! Ends the read side of the stream after an error
    /** The I/O thread discards the rest of the request instead of queuing it
    */
    private endReads(string err, string desc) {
        m_async_inbound_queue.setError(err, desc);
        m_async_reads_done = True;
        m_read_buf.clear();
    }

    #! Send initial response metadata (headers)
    /** @param metadata the metadata to send as initial response headers

        @note Must be called before the first write() call. If called after write(),
        the metadata is silently ignored since headers have already been sent.
    */
    sendInitialMetadata(hash<string, string> metadata) {
        if (!m_headers_sent) {
            hash<string, string> headers = {"content-type": "application/grpc+proto"};
            map headers{$1.key} = $1.value, metadata.pairIterator();
            m_async_stream.sendHeaders(200, headers);
            m_headers_sent = True;
        }
    }

    #! Set custom trailing metadata to send with the response
    /** These are merged with the standard grpc-status/grpc-message trailers
        when the response completes.

        @param metadata the trailing metadata key-value pairs

        @par Example:
        @code{.py}
stream.setTrailingMetadata({"x-server-timing": "dur=42"});
        @endcode
    */
    setTrailingMetadata(hash<string, string> metadata) {
        map m_trailing_metadata{$1.key} = $1.value, metadata.pairIterator();
    }

    #! Get the custom trailing metadata set by the handler
    /** @return the custom trailing metadata
    */
    hash<string, string> getTrailingMetadata() {
        return m_trailing_metadata;
    }

    #! Get the client's request metadata
    /** @return the metadata from the client's request headers
    */
    hash<string, string> clientMetadata() {
        return m_metadata;
    }

    #! Ensure response headers have been sent
    /** Called automatically by write(), but also called by the server
        before sending trailers in case the handler wrote nothing (e.g.,
        an empty server-stream).
    */
    ensureHeadersSent() {
        if (!m_headers_sent) {
            m_async_stream.sendHeaders(200,
                {"content-type": "application/grpc+proto"});
            m_headers_sent = True;
        }
    }
}

} # namespace Grpc
