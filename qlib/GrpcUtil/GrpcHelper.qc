# -*- mode: qore; indent-tabs-mode: nil -*-
#! @file GrpcHelper.qc gRPC framing and header utilities

/*  GrpcHelper.qc Copyright 2026 Qore Technologies, s.r.o.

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

#! gRPC framing and header utility class
/** Provides static methods for gRPC message framing, header construction,
    and timeout formatting.

    gRPC message framing format:
    - 1 byte: compressed flag (0 = uncompressed, 1 = compressed)
    - 4 bytes: big-endian message length
    - N bytes: message data
*/
public class GrpcHelper {
    #! Frame a binary message with the gRPC 5-byte header
    /** @param data the message payload
        @param compressed if True, set the compressed flag
        @return the framed message (5-byte header + payload)
    */
    static binary frameMessage(binary data, bool compressed = False) {
        int len = data.size();
        # Build 5-byte header: [compressed_flag][4 bytes big-endian length]
        binary header = compressed ? <01> : <00>;
        header += chr((len >> 24) & 0xFF);
        header += chr((len >> 16) & 0xFF);
        header += chr((len >> 8) & 0xFF);
        header += chr(len & 0xFF);
        return header + data;
    }

    #! Parse a gRPC-framed message
    /** @param data the framed message data (must be >= 5 bytes)
        @return a hash with \c compressed (bool) and \c data (binary) keys

        @throw GRPC-FRAMING-ERROR if the data is too short
    */
    static hash<auto> unframeMessage(binary data) {
        if (data.size() < 5) {
            throw "GRPC-FRAMING-ERROR", sprintf("gRPC frame too short: %d bytes (minimum 5)", data.size());
        }
        bool compressed = data[0] != 0;
        int len = (data[1] << 24) | (data[2] << 16) | (data[3] << 8) | data[4];
        if (data.size() < 5 + len) {
            throw "GRPC-FRAMING-ERROR", sprintf("gRPC frame declares %d bytes but only %d available",
                len, data.size() - 5);
        }
        return {
            "compressed": compressed,
            "data": data.substr(5, len),
        };
    }

    #! Parse multiple concatenated gRPC-framed messages from a binary buffer
    /** @param data the buffer containing one or more framed messages
        @return a list of hashes, each with \c compressed (bool) and \c data (binary) keys

        @throw GRPC-FRAMING-ERROR if any frame is malformed
    */
    static list<hash<auto>> unframeMessages(binary data) {
        list<hash<auto>> messages = ();
        int offset = 0;
        while (offset < data.size()) {
            if (data.size() - offset < 5) {
                throw "GRPC-FRAMING-ERROR",
                    sprintf("incomplete gRPC frame header at offset %d: %d bytes remaining",
                        offset, data.size() - offset);
            }
            bool compressed = data[offset] != 0;
            int len = (data[offset + 1] << 24) | (data[offset + 2] << 16)
                | (data[offset + 3] << 8) | data[offset + 4];
            if (data.size() - offset - 5 < len) {
                throw "GRPC-FRAMING-ERROR",
                    sprintf("incomplete gRPC frame at offset %d: declares %d bytes but only %d available",
                        offset, len, data.size() - offset - 5);
            }
            messages += {
                "compressed": compressed,
                "data": data.substr(offset + 5, len),
            };
            offset += 5 + len;
        }
        return messages;
    }

    #! Get the size of the next complete gRPC frame in a buffer
    /** @param data the buffer to check
        @return the total frame size (5 + payload), or -1 if incomplete
    */
    static int nextFrameSize(binary data) {
        if (data.size() < 5) {
            return -1;
        }
        int len = (data[1] << 24) | (data[2] << 16) | (data[3] << 8) | data[4];
        int total = 5 + len;
        if (data.size() < total) {
            return -1;
        }
        return total;
    }

    #! Format a timeout value for the grpc-timeout header
    /** @param timeout_ms timeout in milliseconds; a negative number is sent as 0
        @return the formatted timeout string (e.g., \c "5000m" for 5000ms)
    */
    static string formatTimeout(int timeout_ms) {
        # a deadline that has passed; gRPC has no negative numbers
        if (timeout_ms < 0) {
            return "0m";
        }
        if (timeout_ms >= 100000000) {
            return sprintf("%dS", timeout_ms / 1000);
        }
        return sprintf("%dm", timeout_ms);
    }

    #! Parse a grpc-timeout header value
    /** @param value the timeout string (e.g., "5000m", "5S", "100u", "200n")
        @return the timeout in milliseconds, or NOTHING if the format is invalid

        @note gRPC allows at most eight digits; a number of more than twelve digits is read as the largest number of
        twelve digits
    */
    static *int parseTimeout(string value) {
        if (value.empty()) {
            return NOTHING;
        }
        string unit = value[-1];
        *string num_str = value.substr(0, value.size() - 1);
        if (num_str !~ /^[0-9]+$/) {
            return NOTHING;
        }
        # the largest number is small enough that no unit gives an overflow
        int num = num_str.size() > 12 ? 999999999999 : int(num_str);
        switch (unit) {
            case "H": return num * 3600000;
            case "M": return num * 60000;
            case "S": return num * 1000;
            case "m": return num;
            case "u": return num / 1000;
            case "n": return num / 1000000;
            default: return NOTHING;
        }
    }

    #! Returns True if an exception code means that the client can no longer send on an HTTP/2 stream
    /** The server has finished the call (it closed or reset the stream), or the stream or its connection has
        otherwise ended; the call's status is then read from the stream, not from the failed send.

        @param err the exception code raised by a send on the stream

        @return True if the stream is no longer writable
    */
    static bool isStreamNotWritableError(string err) {
        switch (err) {
            case "HTTPCLIENT-STREAM-CLOSED":
            case "HTTPCLIENT-STATE-ERROR":
            case "HTTP2-STREAM-CLOSED":
            case "HTTP2-STREAM-RESET":
            case "HTTP2-STREAM-REFUSED":
                return True;
        }
        return False;
    }

    #! Maps an HTTP/2 \c RST_STREAM error code to a gRPC status code
    /** Follows the gRPC over HTTP/2 protocol: \c REFUSED_STREAM (7) maps to
        \c GRPC_STATUS_UNAVAILABLE, \c CANCEL (8) to \c GRPC_STATUS_CANCELLED,
        \c ENHANCE_YOUR_CALM (11) to \c GRPC_STATUS_RESOURCE_EXHAUSTED, \c INADEQUATE_SECURITY (12)
        to \c GRPC_STATUS_PERMISSION_DENIED, and every other code to
        \c GRPC_STATUS_INTERNAL.

        @param error_code the HTTP/2 error code

        @return the gRPC status code
    */
    static int http2ErrorToStatusCode(int error_code) {
        switch (error_code) {
            case 7: return GRPC_STATUS_UNAVAILABLE;
            case 8: return GRPC_STATUS_CANCELLED;
            case 11: return GRPC_STATUS_RESOURCE_EXHAUSTED;
            case 12: return GRPC_STATUS_PERMISSION_DENIED;
        }
        return GRPC_STATUS_INTERNAL;
    }

    #! Returns the gRPC status code for an error that ended a call on the client without a status from the server
    /** @param err the error: an exception or an error hash with \c err and \c desc keys; a
        \c GRPC-STREAM-ERROR is mapped by the transport error in its \c arg

        @return \c GRPC_STATUS_RESOURCE_EXHAUSTED for \c GRPC-RESOURCE-EXHAUSTED, the status for the
        HTTP/2 error code of a stream reset (see @ref http2ErrorToStatusCode()), and otherwise
        \c GRPC_STATUS_INTERNAL
    */
    static int errorToStatusCode(hash<auto> err) {
        switch (err.err) {
            case "GRPC-RESOURCE-EXHAUSTED":
                return GRPC_STATUS_RESOURCE_EXHAUSTED;
            case "HTTP2-STREAM-RESET": {
                # the reset's error code is only given in the description
                *string code = (err.desc =~ x/error[ _]code[ =]([0-9]+)/)[0];
                return exists code ? http2ErrorToStatusCode(code.toInt()) : GRPC_STATUS_INTERNAL;
            }
            case "GRPC-STREAM-ERROR":
                if (err.arg.typeCode() == NT_HASH && err.arg.err) {
                    return errorToStatusCode(err.arg);
                }
                break;
        }
        return GRPC_STATUS_INTERNAL;
    }

    #! Returns a status message encoded for the \c grpc-message trailer
    /** The gRPC protocol carries the status message percent-encoded: the UTF-8 bytes of the message other than the
        printable ASCII characters (space to \c "~") and the percent sign itself are written as \c "%XX".  A message
        with a line break or a NUL character, such as an exception description, can therefore be sent in the trailer.

        @param msg the status message

        @return the message encoded for the \c grpc-message trailer

        @par Example:
        @code{.py}
# "order 17 not found%0Ain warehouse W1"
string value = GrpcHelper::encodeStatusMessage("order 17 not found\nin warehouse W1");
        @endcode

        @see decodeStatusMessage()
    */
    static string encodeStatusMessage(string msg) {
        binary data = binary(convert_encoding(msg, "UTF-8"));
        string rv = "";
        for (int i = 0; i < data.size(); ++i) {
            int c = data[i];
            if (c >= 0x20 && c <= 0x7e && c != 0x25) {
                rv += chr(c);
            } else {
                rv += sprintf("%%%02X", c);
            }
        }
        return rv;
    }

    #! Returns the status message decoded from the value of a \c grpc-message trailer
    /** The value is percent-decoded as the gRPC protocol requires.  A value that cannot be decoded, because a
        percent-encoded sequence is not valid UTF-8, is returned as it was received, as the protocol requires: a
        status message is never refused.

        @param value the value of the \c grpc-message trailer

        @return the decoded status message

        @see encodeStatusMessage()
    */
    static string decodeStatusMessage(string value) {
        if (!value.contains("%")) {
            return value;
        }
        try {
            return decode_url(value);
        } catch (hash<ExceptionInfo> ex) {
            if (ex.err != "URL-ENCODING-ERROR") {
                rethrow;
            }
        }
        return value;
    }

    #! Extract the gRPC call status and metadata from an HTTP response
    /** Handles the three ways a gRPC peer can report the outcome of a call:
        - the normal case, where \c grpc-status is in the response trailers;
        - the <b>Trailers-Only</b> response (gRPC spec), where a server that
          fails before producing any message sends a single \c HEADERS frame
          carrying \c grpc-status — this is what grpc-go, grpc-java, and
          grpc-python send for \c UNIMPLEMENTED, and reading only the trailers
          reports such a failure as @ref Qore::GRPC_STATUS_OK;
        - a non-gRPC HTTP failure status, where the peer is not a gRPC server at
          all (a proxy error, a wrong path on a plain HTTP server) and there is
          no gRPC status to report.

        @param response the HTTP response hash (\c status_code, \c headers,
        \c trailers)

        @return a @ref Qore::Grpc::GrpcCallResult "GrpcCallResult" with the
        status and metadata filled in; \c body is left empty for the caller

        @note \c grpc-status and \c grpc-message are excluded from both metadata
        hashes; they are reported as \c status_code and \c status_message
    */
    static hash<GrpcCallResult> parseCallStatus(*hash<auto> response) {
        int status_code = GRPC_STATUS_OK;
        string status_message = "OK";
        hash<string, string> trailing_metadata();
        hash<string, string> initial_metadata();

        # A Trailers-Only response carries the status in the response headers;
        # prefer the trailers when they actually carry a status.
        *hash<auto> status_source = exists response.trailers."grpc-status"
            ? response.trailers
            : response.headers;
        if (exists status_source."grpc-status") {
            string raw_status = status_source."grpc-status".toString();
            if (raw_status !~ /^[0-9]+$/) {
                # a malformed status must not be read as 0 (= OK) by int()
                status_code = GRPC_STATUS_INTERNAL;
                status_message = sprintf("the server sent an invalid grpc-status "
                    "value: %y", raw_status);
            } else {
                status_code = raw_status.toInt();
                if (status_source."grpc-message".val()) {
                    # the status message is percent-encoded
                    status_message = GrpcHelper::decodeStatusMessage(status_source."grpc-message".toString());
                } else if (status_code != GRPC_STATUS_OK) {
                    status_message = sprintf("gRPC status %d", status_code);
                }
            }
        } else if (response.status_code && response.status_code >= 300) {
            status_code = GRPC_STATUS_INTERNAL;
            status_message = sprintf("the server returned HTTP status %d without a "
                "gRPC status", response.status_code);
        }

        if (response.headers) {
            map initial_metadata{$1.key} = $1.value.toString(),
                response.headers.pairIterator(),
                $1.key !~ /^:/ && $1.key != "grpc-status" && $1.key != "grpc-message";
        }
        if (response.trailers) {
            map trailing_metadata{$1.key} = $1.value.toString(),
                response.trailers.pairIterator(),
                $1.key != "grpc-status" && $1.key != "grpc-message";
        }

        return <GrpcCallResult>{
            "body": {},
            "status_code": status_code,
            "status_message": status_message,
            "trailing_metadata": trailing_metadata,
            "initial_metadata": initial_metadata,
        };
    }

    #! Build standard gRPC request headers
    /** @param method_path the full gRPC method path (e.g., "/package.Service/Method")
        @param opts optional call options
        @return a hash of HTTP/2 headers for the request
    */
    static hash<string, string> buildRequestHeaders(string method_path,
            *hash<GrpcCallOptions> opts) {
        hash<string, string> headers = {
            "content-type": "application/grpc+proto",
            "te": "trailers",
        };

        if (opts.timeout_ms) {
            headers."grpc-timeout" = GrpcHelper::formatTimeout(opts.timeout_ms);
        }
        if (opts.compression) {
            headers."grpc-encoding" = opts.compression;
        }
        if (opts.metadata) {
            map headers{$1.key} = $1.value, opts.metadata.pairIterator();
        }

        return headers;
    }
}

} # namespace Grpc
