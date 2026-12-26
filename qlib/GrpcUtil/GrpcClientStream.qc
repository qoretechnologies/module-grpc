# -*- mode: qore; indent-tabs-mode: nil -*-
#! @file GrpcClientStream.qc gRPC client stream for streaming RPC calls

/*  GrpcClientStream.qc Copyright 2026 Qore Technologies, s.r.o.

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

#! gRPC client stream for streaming RPC calls
/** Wraps @ref HttpClientIo::HttpClientStreamHandle for gRPC streaming
    (server-streaming, client-streaming, and bidirectional).

    @par Server-streaming example:
    @code{.py}
GrpcClientStream stream = client.serverStream("ServerStream", {"name": "World"});
*hash<auto> msg;
while (exists (msg = stream.read())) {
    printf("Received: %y\n", msg);
}
hash<GrpcCallResult> result = stream.finish();
    @endcode

    @par Client-streaming example:
    @code{.py}
GrpcClientStream stream = client.clientStream("ClientStream");
stream.write({"name": "msg1"});
stream.write({"name": "msg2"});
stream.writesDone();
hash<GrpcCallResult> result = stream.finish();
    @endcode

    If not all messages can be sent, for example because their source fails, call @ref cancel(): @ref finish() ends the
    client's messages, so that the server takes those sent until then as the complete request
    @code{.py}
GrpcClientStream stream = client.clientStream("ClientStream");
{
    on_error {
        stream.cancel();
    }
    map stream.write($1), source;
}
hash<GrpcCallResult> result = stream.finish();
    @endcode
*/
public class GrpcClientStream {
    private {
        #! The HTTP/2 stream handle
        HttpClientIo::HttpClientStreamHandle m_stream;

        #! The protobuf schema
        ProtobufSchema m_schema;

        #! Message type for reading (response type)
        string m_read_type;

        #! Message type for writing (request type)
        string m_write_type;

        #! Whether reads are done (END_STREAM received)
        bool m_reads_done = False;

        #! Whether writesDone() has been called
        bool m_writes_done = False;

        #! Read buffer for accumulating partial gRPC frames
        GrpcFrameBuffer m_read_buf;

        #! The error that ended the stream locally, reported by finish()
        *hash<ExceptionInfo> m_error;

        #! The error of the last write(), if none of its message was sent although the stream had not ended
        *hash<ExceptionInfo> m_write_error;

        #! The error of a send on a stream that had not ended, if it is not known whether the data was sent
        *hash<ExceptionInfo> m_send_error;

        #! Whether cancel() has been called before the call finished
        bool m_cancelled = False;

        #! Last response body decoded (for client-streaming finish())
        hash<auto> m_last_body;
    }

    #! Create a client stream
    /** @param stream the HTTP/2 stream handle (already in streaming mode)
        @param schema the protobuf schema
        @param read_type message type for decoding received messages
        @param write_type message type for encoding sent messages
        @param writes_done if True, writes are already complete (server-streaming)
        @param max_message_size the maximum size in bytes of a received message, as declared by its gRPC frame;
        <= 0 means no limit
    */
    constructor(HttpClientIo::HttpClientStreamHandle stream,
            ProtobufSchema schema, string read_type, string write_type,
            bool writes_done = False, int max_message_size = 0) {
        m_read_buf = new GrpcFrameBuffer(max_message_size);
        m_stream = stream;
        m_schema = schema;
        m_read_type = read_type;
        m_write_type = write_type;
        m_writes_done = writes_done;
    }

    #! Read the next message from the stream
    /** @param timeout optional read timeout
        @return a decoded message hash, or NOTHING if the stream has ended or
        the read timed out (call @ref readsDone() to distinguish end-of-stream
        from a timeout).  Note that a valid protobuf message without fields
        (such as `google.protobuf.Empty`) or with all fields in unset `oneof`
        groups decodes to an empty hash (`{}`), which is false in Qore;
        callers must test the return value with `exists` (e.g.
        `while (exists (*hash<auto> msg = stream.read()))`) rather than
        truthiness

        @throw GRPC-STREAM-ERROR if a stream error occurs
        @throw GRPC-RESOURCE-EXHAUSTED if the message exceeds the maximum message size; the stream is cancelled, and
        @ref finish() returns \c RESOURCE_EXHAUSTED
    */
    *hash<auto> read(*timeout timeout) {
        return readIntern(timeout ? timeout : 30s);
    }

    #! Reads the next message; see @ref read()
    /** @param timeout the read timeout; 0 reads only what has arrived already
    */
    private *hash<auto> readIntern(timeout timeout) {
        while (True) {
            # Try to parse a complete gRPC frame from buffer
            *hash<auto> msg = tryParseFrame();
            if (exists msg) {
                m_last_body = msg;
                return msg;
            }
            if (m_reads_done) {
                return NOTHING;
            }

            # Need more data
            auto data = m_stream.readData(timeout);
            if (!exists data) {
                # Timeout
                return NOTHING;
            }
            if (data.typeCode() == NT_HASH) {
                if (data.end_stream) {
                    m_reads_done = True;
                    # Try to parse remaining buffer; leave any further complete frames
                    # for subsequent read() calls and discard only an unrecoverable partial frame
                    *hash<auto> remaining = tryParseFrame();
                    if (exists remaining) {
                        m_last_body = remaining;
                    } else {
                        m_read_buf.clear();
                    }
                    return remaining;
                }
                if (data.error) {
                    throw "GRPC-STREAM-ERROR", sprintf("stream error: %y", data.error), data.error;
                }
                # Headers-only or other metadata hash (e.g. the status_code +
                # headers event the H2 MultiplexPoll emits for non-CONNECT
                # streaming streams before the first body fragment).  Per the
                # HttpClientIo::Http2ClientStreamHandle::readData() contract
                # ("callers handle unknown hashes by skipping them"), skip and
                # keep reading for the actual gRPC DATA frames.
                continue;
            }

            # Append data to buffer
            m_read_buf.add(data);
        }
    }

    #! Write a message to the stream
    /** @param message the message to send

        @throw GRPC-STREAM-ERROR if the stream is not writable: the write side has been closed, or the server has
        finished the call, in which case @ref finish() returns the call's status; for a failed send, the exception's
        \c arg is the transport error
        @throw HTTP2-FLOW-CONTROL if the server did not take the data of earlier messages in time; the message was not
        sent, and can be sent again

        @note if this method raises an exception because the message cannot be encoded, or with
        \c HTTP2-FLOW-CONTROL, the message was not sent; unless another message is sent or @ref writesDone() is called
        after that, @ref finish() cancels the call instead of ending the client's messages.  After any other error of a
        send on a stream that has not ended, for example if the thread is cancelled, it is not known whether the
        message was sent: this method and @ref writesDone() then raise \c GRPC-STREAM-ERROR, and @ref finish() cancels
        the call.
    */
    write(hash<auto> message) {
        if (m_writes_done) {
            throw "GRPC-STREAM-ERROR", "the write side of the stream is closed";
        }
        checkSendError();
        if (m_reads_done) {
            throw "GRPC-STREAM-ERROR", "the call has finished; call finish() for its status";
        }
        binary framed;
        try {
            framed = GrpcHelper::frameMessage(m_schema.encode(m_write_type, message));
        } catch (hash<ExceptionInfo> ex) {
            messageNotSent(ex);
            rethrow;
        }
        send(framed, False);
        remove m_write_error;
    }

    #! Records that a message of the request could not be made and is not sent
    /** For classes that make the messages of this stream from other data: if this fails, @ref write() is not called,
        and the stream cannot see that a message is missing.  The effect is that of a @ref write() whose message cannot
        be encoded: unless another message is sent or @ref writesDone() is called after that, @ref finish() cancels the
        call and returns the error.

        @param ex the error

        @since GrpcUtil 1.1
    */
    messageNotSent(hash<ExceptionInfo> ex) {
        m_write_error = ex;
    }

    #! Signal that no more messages will be written
    /** Sends END_STREAM on the client side. Required before the server
        can send its response for client-streaming calls.

        Safe to call multiple times; subsequent calls are no-ops.

        @throw GRPC-STREAM-ERROR if the server reset the stream or the stream otherwise failed before the
        half-close, or if it is not known whether an earlier message was sent (see @ref write()); the exception's
        \c arg is the transport error, and @ref finish() returns the call's status
    */
    writesDone() {
        if (!m_writes_done) {
            checkSendError();
            m_writes_done = True;
            # a half-close of a stream that has completed, or that the server closed cleanly, is a no-op; one that
            # the server reset with an error code raises the reset
            send(binary(), True);
        }
    }

    #! Raises GRPC-STREAM-ERROR if it is not known whether an earlier message was sent
    private checkSendError() {
        if (m_send_error) {
            throw "GRPC-STREAM-ERROR", sprintf("an earlier send failed (%s: %s); call finish() for the call's "
                "status", m_send_error.err, m_send_error.desc), m_send_error;
        }
    }

    #! Sends data on the stream, raising GRPC-STREAM-ERROR if the stream is no longer writable
    private send(binary data, bool end_stream) {
        try {
            m_stream.sendData(data, end_stream);
        } catch (hash<ExceptionInfo> ex) {
            if (!GrpcHelper::isStreamNotWritableError(ex.err)) {
                # the stream is still open: only for HTTP2-FLOW-CONTROL does the transport guarantee that no data was
                # sent, so that the message can be sent again
                if (ex.err == "HTTP2-FLOW-CONTROL" && !end_stream) {
                    m_write_error = ex;
                } else {
                    m_send_error = ex;
                }
                rethrow;
            }
            m_writes_done = True;
            throw "GRPC-STREAM-ERROR", sprintf("the stream is no longer writable (%s: %s); call finish() for the "
                "call's status", ex.err, ex.desc), ex;
        }
    }

    #! Get the final call result (status from trailers)
    /** Automatically calls writesDone() if not already called.
        Reads any remaining messages and extracts the gRPC status.

        The server takes the messages sent until then as the complete request: call @ref cancel() instead of or before
        this method if not all messages were sent.  If the last @ref write() failed and its message was not sent, or if
        it is not known whether data was sent (see @ref write()), this method cancels the call and returns the error of
        the failed send.  If the server had finished the call already, its status is returned instead.

        @return a @ref Qore::Grpc::GrpcCallResult with response body and status info; a status the server sent always
        wins; if the stream ended without one, the status is derived from the error that ended it (see
        @ref Grpc::GrpcHelper::errorToStatusCode()): \c GRPC_STATUS_RESOURCE_EXHAUSTED for a message
        over the maximum message size, the status for the HTTP/2 error code of a stream reset, \c GRPC_STATUS_CANCELLED
        for a call cancelled with @ref cancel(), and otherwise \c GRPC_STATUS_INTERNAL

        @note this method does not raise for a failed half-close or a failed read; the failure is reported in the
        result

        @see @ref Grpc::GrpcHelper::parseCallStatus() for the status sources
        covered (trailers, a Trailers-Only response, a non-gRPC HTTP failure)
    */
    hash<GrpcCallResult> finish() {
        # Auto-close writes if needed; a failed half-close must not hide the status the server sent
        *hash<ExceptionInfo> close_error;
        # nothing may end the messages of a cancelled call
        if (!m_cancelled) {
            if (!m_write_error && !m_send_error) {
                try {
                    writesDone();
                } catch (hash<ExceptionInfo> ex) {
                    close_error = ex;
                }
            }
            # the request is not complete, and must not look so to the server (qoretechnologies/qore#9738)
            *hash<ExceptionInfo> unsent = m_send_error ?? (m_writes_done ? NOTHING : m_write_error);
            if (unsent) {
                cancelIncomplete(unsent);
            }
        }

        # Drain remaining messages — catch errors so we can still return status
        *hash<ExceptionInfo> drain_error;
        try {
            while (!readsDone()) {
                read();
            }
        } catch (hash<ExceptionInfo> ex) {
            m_reads_done = True;
            m_read_buf.clear();
            drain_error = ex;
        }

        hash<GrpcCallResult> result = GrpcHelper::parseCallStatus(m_stream.getResponse());
        result.body = m_last_body ?? {};
        # a local failure only reports a status the server never sent itself
        *hash<ExceptionInfo> error = m_error ?? drain_error ?? close_error;
        if (error && result.status_code == GRPC_STATUS_OK) {
            result.status_code = GrpcHelper::errorToStatusCode(error);
            result.status_message = sprintf("%s: %s", error.err, error.desc);
        } else if (m_cancelled && result.status_code == GRPC_STATUS_OK) {
            result.status_code = GRPC_STATUS_CANCELLED;
            result.status_message = "stream cancelled by client";
        }
        return result;
    }

    #! Cancels a call whose request is not complete, after reading what the server has sent already
    /** @param error the error of the message that was not sent; it is the error of the call if the server had not
        finished the call
    */
    private cancelIncomplete(hash<ExceptionInfo> error) {
        on_exit {
            cancel();
        }
        try {
            # a status of the server that has arrived tells more than the error of the send
            while (!readsDone()) {
                if (!exists readIntern(0s)) {
                    break;
                }
            }
        } catch (hash<ExceptionInfo> ex) {
            m_reads_done = True;
            m_read_buf.clear();
            m_error = m_error ?? ex;
        }
        if (!readsDone()) {
            m_error = m_error ?? error;
        }
    }

    #! Returns True if the stream has received END_STREAM from the server
    /** @return True if reads are done and no more data will arrive
    */
    bool readsDone() {
        return m_reads_done && !m_read_buf.hasFrame();
    }

    #! Cancel the stream
    /** Sends RST_STREAM to abort the stream. Any unread messages are discarded.

        The server does not take the messages sent until then as the complete request.  If the call had not finished,
        @ref finish() returns \c GRPC_STATUS_CANCELLED after that.
    */
    cancel() {
        if (!m_reads_done) {
            m_cancelled = True;
        }
        m_reads_done = True;
        m_read_buf.clear();
        m_stream.cancel();
    }

    #! Try to parse a complete gRPC frame from the read buffer
    private *hash<auto> tryParseFrame() {
        *binary msg_data;
        try {
            msg_data = m_read_buf.takeFrame();
        } catch (hash<ExceptionInfo> ex) {
            if (ex.err == "GRPC-RESOURCE-EXHAUSTED") {
                # the message is not read: stop the server sending the rest of the stream
                m_error = ex;
                m_reads_done = True;
                m_read_buf.clear();
                try {
                    m_stream.cancel();
                } catch (hash<ExceptionInfo> ex1) {
                    # the stream is already in a terminal state
                }
            }
            rethrow;
        }
        if (!exists msg_data) {
            return NOTHING;
        }
        return m_schema.decode(m_read_type, msg_data);
    }
}

} # namespace Grpc
