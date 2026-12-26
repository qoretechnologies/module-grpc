# -*- mode: qore; indent-tabs-mode: nil -*-
#! @file GrpcServerAsync.qc Async-only gRPC server built on HttpServerAsyncIo

/*  GrpcServerAsync.qc Copyright 2026 Qore Technologies, s.r.o.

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

#! Async-only gRPC server built on HttpServerAsyncIo
/** Preserves @ref GrpcServer's public API (constructor, @ref registerHandler,
    @ref addInsecurePort, @ref addSecurePort, @ref start, @ref wait,
    @ref shutdown, @ref isRunning) but calls no sync HTTP/2 socket methods and
    acquires no socket-wrapper lock on the handler thread.

    Listener management and per-request dispatch run on @ref HttpServerAsyncIo's
    async I/O controller; response writes go through @ref AsyncSocketIo::AsyncHttp2ServerStream
    which routes headers / DATA / trailers through the @c *Async Socket methods
    introduced with @ref AsyncSocketIo::AsyncHttp2ServerStream "AsyncHttp2ServerStream".

    Scope of this first-landing: unary dispatch only.  Server-streaming,
    client-streaming, and bidi paths will follow once the unary canary is
    green against the @c module-grpc test suite; see
    @c qore/design/grpc-server-async-migration.md.
*/
public class GrpcServerAsync inherits HttpServerAsyncIo::HttpAsyncTarget {
    private {
        #! Protobuf schema
        ProtobufSchema m_schema;

        #! Server options
        *hash<GrpcServerOptions> m_opts;

        #! Registered handlers: key = "service/method", value = code callback
        hash<string, code> m_handlers;

        #! Method info cache: key = "service/method"
        hash<string, hash<ProtobufMethodInfo>> m_method_info;

        #! Service info from schema
        hash<string, hash<ProtobufServiceInfo>> m_services;

        #! Listener sockets, each wrapped in an HttpListener on start()
        /** Each entry has the socket as \c sock and, for a secure port, its TLS configuration as \c tls (see
            getListenerTls()): both are added at once, so that a secure port cannot be started without its configuration
        */
        list<hash<auto>> m_listeners;

        #! Running state flag
        bool m_running = False;

        #! State lock
        Mutex m_mutex();

        #! Async I/O controller driving all listeners
        *HttpServerAsyncIo::HttpAsyncSocketIoController m_ctl;

        #! Reflection service instance (kept alive for handler closures)
        /** Set when @c opts.enable_reflection is True at construction — the
            reflection service builds a combined schema (user schema + the
            ServerReflection protobuf definitions) and registers a handler
            for \c ServerReflection/ServerReflectionInfo on this server.
        */
        *GrpcReflectionService m_reflection;

        #! The maximum size of a request message; <= 0 means no limit
        int m_max_message_size;

        #! The maximum number of calls at the same time; <= 0 means no limit
        int m_max_calls;

        #! The number of calls that are waiting for a handler thread or running
        int m_calls = 0;

        #! Protects \c m_calls
        Mutex m_call_lck();

        #! The memory of the requests of all calls
        GrpcServerMemory m_memory;

        #! The maximum time in milliseconds for a request to arrive; <= 0 means no limit
        int m_max_request_time;

        #! The decoders of the request messages: key = message type
        hash<string, GrpcMessageDecoder> m_decoders;

        #! Counter used by @ref wait() for deterministic shutdown wakeup
        /** Incremented to 1 in start(), decremented to 0 in shutdown() */
        Counter m_lifecycle(0);
    }

    public {
        #! The default maximum size of a request message in bytes (4 MiB)
        const DefaultMaxMessageSize = 4 * 1024 * 1024;

        #! The default maximum number of values of a request message
        const DefaultMaxMessageValues = 1000000;

        #! The default maximum number of calls at the same time
        const DefaultMaxConcurrentCalls = 1000;

        #! The default maximum memory of the requests of all calls in bytes (1 GiB)
        const DefaultMaxRequestMemory = 1024 * 1024 * 1024;

        #! The default maximum time in milliseconds for the request of a unary or server-streaming call to arrive
        /** A message of the default maximum size arrives in this time with 35 KB/s */
        const DefaultMaxRequestTime = 120000;

        #! The longest timeout of a call in milliseconds (99999999 hours, the longest one that gRPC allows)
        const LongestCallTimeout = 99999999 * 3600000;

        #! The longest time that \c max_request_time can give, in milliseconds (24 days); a larger value means this
        const LongestRequestTime = 0x7fffffff;

        #! The maximum time in milliseconds between two parts of such a request
        const MaxRequestDataWait = 30000;
    }

    #! Create an async gRPC server
    /** @param schema the protobuf schema containing service definitions
        @param opts optional server options (same shape as @ref GrpcServer)
    */
    constructor(ProtobufSchema schema, *hash<GrpcServerOptions> opts) {
        m_opts = opts;
        m_max_message_size = opts.max_message_size ?? DefaultMaxMessageSize;
        m_max_calls = opts.max_concurrent_calls ?? DefaultMaxConcurrentCalls;
        m_memory = new GrpcServerMemory(opts.max_request_memory ?? DefaultMaxRequestMemory);
        m_max_request_time = min(opts.max_request_time ?? DefaultMaxRequestTime, LongestRequestTime);

        if (opts.enable_reflection) {
            GrpcReflectionService reflection(schema);
            m_schema = reflection.getCombinedSchema();
            m_reflection = reflection;
        } else {
            m_schema = schema;
        }

        GrpcMessageLimit limit(m_schema.serializeFileDescriptors(),
            opts.max_message_values ?? DefaultMaxMessageValues, GrpcMessageDecoder::MaxDepth);
        list<auto> services = m_schema.services();
        for (int i = 0; i < services.size(); ++i) {
            m_services{services[i].name} = services[i];
            for (int j = 0; j < services[i].methods.size(); ++j) {
                hash<ProtobufMethodInfo> method = services[i].methods[j];
                m_method_info{services[i].name + "/" + method.name} = method;
                if (!m_decoders{method.input_type}) {
                    m_decoders{method.input_type} = new GrpcMessageDecoder(m_schema, method.input_type, limit);
                }
            }
        }

        if (m_reflection) {
            m_reflection.registerHandlers(self);
        }
    }

    #! Returns the protobuf schema used by this server
    ProtobufSchema getSchema() {
        return m_schema;
    }

    #! Register a handler for a service method (same contract as @ref GrpcServer)
    registerHandler(string service, string method, code handler) {
        string key = service + "/" + method;
        if (!m_method_info{key}) {
            throw "GRPC-HANDLER-ERROR",
                sprintf("method '%s/%s' not found in schema", service, method);
        }
        m_handlers{key} = handler;
    }

    #! Add an insecure (plaintext h2c) listener
    /** The listener socket is bound with \c SO_REUSEADDR, as servers are, so a server can bind the port again
        while connections of an earlier server on the port, which bound it in the same way, are still in
        \c TIME_WAIT or \c FIN_WAIT_2; a port that another socket listens on is still refused.  On Linux the
        earlier server must have bound the port with \c SO_REUSEADDR as well; on macOS it need not.

        @param addr the address to bind, as \c "host:port"; port \c 0 binds a port assigned by the system

        @return the port bound

        @throw GRPC-BIND-ERROR the address cannot be bound or the socket cannot listen; the message names the system
        error and its error number
    */
    int addInsecurePort(string addr) {
        Socket sock = bindListener(addr);
        int port = sock.getPort();
        AutoLock al(m_mutex);
        push m_listeners, {"sock": sock};
        return port;
    }

    #! Add a secure (TLS) listener
    /** The cert/key are passed to @ref HttpServerAsyncIo::HttpAsyncSocketIoController::addListener
        at start() time rather than installed on the Socket here — the async
        controller performs the TLS handshake per accepted connection via its
        HttpAcceptPollOperation, which needs the cert/key at accept time.

        The listener socket is bound as described for @ref addInsecurePort().

        @param addr the address to bind, as \c "host:port"; port \c 0 binds a port assigned by the system
        @param ssl the certificate and key of the server and the rules for client certificates:
        - \c server_cert and \c server_key are required
        - with \c root_certs, the chain of a certificate that a client presents must end in one of these root CA
          certificates; a client without a certificate is accepted
        - with \c require_client_auth, a client must also present such a certificate; it needs \c root_certs, as the
          CA certificates of the system would admit every client with a certificate of a public CA
        .
        A client that is refused fails in the TLS handshake, and none of its calls is handled.

        @return the port bound

        @throw GRPC-BIND-ERROR the address cannot be bound or the socket cannot listen; the message names the system
        error and its error number
        @throw GRPC-SSL-OPTION-ERROR an option is missing, or is one that applies only to a channel (\c client_cert,
        \c client_key and \c verify_mode), or the first certificate of a text or a key is not valid, or
        \c server_key is not the key of \c server_cert; no port is bound
    */
    int addSecurePort(string addr, hash<GrpcSslOptions> ssl) {
        hash<auto> config = getListenerTls(ssl);
        Socket sock = bindListener(addr);
        if (config.trust_store) {
            # each accepted socket gets the trust store of its listener
            sock.setSslTrustStore(config.trust_store);
        }
        int port = sock.getPort();
        AutoLock al(m_mutex);
        push m_listeners, {"sock": sock, "tls": config};
        return port;
    }

    #! Returns the certificate, the key and the rules for client certificates of a secure listener
    /** Every option that is set is applied, or it is an error: an option that is ignored would leave the server open
        without a sign of it
    */
    private static hash<auto> getListenerTls(hash<GrpcSslOptions> ssl) {
        foreach string opt in (("client_cert", "client_key", "verify_mode")) {
            if (ssl{opt}.val()) {
                throw "GRPC-SSL-OPTION-ERROR", sprintf("the %y option applies only to a channel; a secure port "
                    "verifies the certificates of clients with \"root_certs\" and \"require_client_auth\"", opt);
            }
        }
        hash<auto> rv = {
            "verify": SSL_VERIFY_NONE,
        } + GrpcHelper::getKeyPair(ssl.server_cert, ssl.server_key, "server_cert", "server_key");
        if (exists ssl.root_certs) {
            rv.trust_store = GrpcHelper::getTrustStore(ssl.root_certs);
            rv.verify = SSL_VERIFY_PEER;
        }
        if (ssl.require_client_auth) {
            if (!rv.trust_store) {
                throw "GRPC-SSL-OPTION-ERROR", "the \"require_client_auth\" option needs \"root_certs\" with the CA "
                    "certificates in which the chains of the certificates of the clients end";
            }
            rv.verify |= SSL_VERIFY_FAIL_IF_NO_PEER_CERT;
        }
        return rv;
    }

    #! Returns a socket bound to the given address and listening, or throws GRPC-BIND-ERROR naming the cause
    /** Socket::bind() and Socket::listen() report a failure by their return value and errno(); without the check
        a failed bind surfaced only as the SOCKET-NOT-OPEN exception of the listen() call that followed it.
    */
    private Socket bindListener(string addr) {
        Socket sock();
        if (sock.bind(addr, True)) {
            int err = errno();
            throw "GRPC-BIND-ERROR", sprintf("failed to bind '%s': %s (errno %d)", addr, strerror(err), err);
        }
        if (sock.listen()) {
            int err = errno();
            throw "GRPC-BIND-ERROR", sprintf("failed to listen on '%s': %s (errno %d)", addr, strerror(err), err);
        }
        return sock;
    }

    #! Start the server (non-blocking)
    start() {
        AutoLock al(m_mutex);
        if (m_running) {
            throw "GRPC-SERVER-ERROR", "server is already running";
        }
        AsyncSocketIo::AsyncSocketIoController ctrl
            = AsyncSocketIo::getGlobalAsyncIoController();
        m_ctl = createController(ctrl);
        m_ctl.start();

        for (int i = 0; i < m_listeners.size(); ++i) {
            Socket listener = m_listeners[i].sock;
            *hash<auto> ssl_cfg = m_listeners[i].tls;
            bool ssl = exists ssl_cfg;
            # gRPC is HTTP/2 only — pin the version so the listener does not
            # fall back to HTTP/1.x.  Plaintext (h2c) for insecure ports,
            # TLS + ALPN-negotiated h2 for secure ports.
            string http_version = ssl
                ? HttpServerAsyncIo::HttpVersionMode::Http20
                : HttpServerAsyncIo::HttpVersionMode::H2c;
            # a certificate of a client is verified, and one that is not valid is refused, only with a trust store
            int verify = ssl_cfg.verify ?? SSL_VERIFY_NONE;
            # the listener limits the request data it buffers for a stream before the data is read
            m_ctl.addListener(listener, self, ssl, ssl_cfg.cert, ssl_cfg.key, http_version, verify,
                verify == SSL_VERIFY_NONE, False, m_opts.max_request_body_size ?? 0);
        }

        m_lifecycle.inc();
        m_running = True;
    }

    #! Block until the server shuts down
    /** Waits on the lifecycle Counter — no polling.  shutdown() drops the
        counter to zero and any waiters wake deterministically.
    */
    wait() {
        m_lifecycle.waitForZero();
    }

    #! Shut down the server
    shutdown(*int timeout_ms) {
        {
            AutoLock al(m_mutex);
            if (!m_running) {
                return;
            }
            m_running = False;
        }
        if (exists m_ctl) {
            m_ctl.stop();
        }
        for (int i = 0; i < m_listeners.size(); ++i) {
            try { m_listeners[i].sock.close(); } catch () {}
        }
        m_lifecycle.dec();
    }

    #! Check if the server is running
    bool isRunning() {
        return m_running;
    }

    # =========================================================================
    # HttpAsyncTarget callbacks
    # =========================================================================

    #! Called before a request gets a handler thread: refuses a call over the maximum number of calls
    *hash<HttpRequestResultInfo> prepareHttpRequest(hash<HttpConnectionInfo> info) {
        # a CONNECT request opens a tunnel, whose data is queued without a limit; gRPC has none
        if (info.header_info.is_extended_connect) {
            if (*Queue tunnel = info.header_info.stream_data_queue) {
                tunnel.setError("GRPC-UNIMPLEMENTED", "gRPC does not support the CONNECT method");
            }
            info.sock.resetHttp2Stream(info.header_info.stream_id);
            return grpcResponseInfo();
        }
        {
            AutoLock al(m_call_lck);
            if (m_max_calls <= 0 || m_calls < m_max_calls || !info.header_info.http2) {
                ++m_calls;
                return NOTHING;
            }
        }
        sendGrpcError(info.sock, info.header_info.stream_id, GRPC_STATUS_RESOURCE_EXHAUSTED,
            "the server is processing the maximum number of calls; try again later", info.header_info.io_wake);
        return grpcResponseInfo();
    }

    #! Called instead of onHttpRequest() for a prepared request that cannot be handled
    cancelPreparedHttpRequest(hash<HttpConnectionInfo> info) {
        callEnded();
    }

    #! Called by the async I/O controller when an HTTP/2 request is ready
    hash<HttpRequestResultInfo> onHttpRequest(hash<HttpConnectionInfo> info) {
        on_exit callEnded();
        # Must be HTTP/2 — gRPC requires it.  If a client somehow sent HTTP/1
        # to a gRPC listener, refuse with a plain 505 so the I/O thread doesn't
        # get stuck waiting for h2op plumbing.
        if (!info.header_info.http2) {
            return <HttpRequestResultInfo>{
                "code": 505,
                "status_message": "HTTP Version Not Supported",
                "hdr": {"content-type": "text/plain"},
                "body": "gRPC requires HTTP/2",
                "close": True,
            };
        }

        int stream_id = info.header_info.stream_id;
        Socket sock = info.sock;

        # Extract gRPC metadata + deadline from the H2 HEADERS
        hash<string, string> metadata = extractMetadata(info.hdr);
        *date deadline = parseDeadline(\metadata);

        # Extract io_wake early — every outgoing write below requires it to
        # ensure prompt I/O-thread flushes of the pending frames.
        *code<nothing()> io_wake = info.header_info.io_wake;

        string path = info.hdr."path" ?? info.hdr.":path" ?? "";

        # The data of the request goes to a queue for one chunk: the rest stays in the stream, whose window the client
        # cannot exceed.  It is registered first, so that a slow authorization does not stop the other calls of the
        # connection
        GrpcCallMemory memory(m_memory);
        on_exit memory.close();
        *Queue inbound = registerInboundQueue(info);
        # the I/O thread discards the data that no one will read
        on_exit if (inbound) {
            inbound.setError("GRPC-CANCELLED", "the call has ended");
        }

        # Route: /<full_service>/<method>
        *hash<auto> route = resolveRoute(path);

        # the method that is called is authorized, not the path of the request, which can name it in another way
        if (!authorizeCall(route ? route.method_info.full_path : path, metadata, sock, stream_id, io_wake)) {
            return grpcResponseInfo();
        }

        if (!route) {
            sendGrpcError(sock, stream_id, GRPC_STATUS_UNIMPLEMENTED,
                sprintf("invalid gRPC path: %y", path), io_wake);
            return grpcResponseInfo();
        }
        string handler_key = route.handler_key;
        hash<ProtobufMethodInfo> method_info = route.method_info;
        *code handler = m_handlers{handler_key};
        if (!handler) {
            sendGrpcError(sock, stream_id, GRPC_STATUS_UNIMPLEMENTED,
                sprintf("method not found: %s", handler_key), io_wake);
            return grpcResponseInfo();
        }

        GrpcMessageDecoder decoder = m_decoders{method_info.input_type};

        if (method_info.server_streaming && method_info.client_streaming) {
            # Bidi: live+async mode — handler runs immediately, reads from an
            # inbound Queue fed by the I/O thread, writes via *Async methods.
            # No pre-drain of the request body — that would block the
            # interactive read-write-read-write pattern.
            handleBidiStreamLive(sock, stream_id, handler, method_info,
                metadata, deadline, io_wake, inbound ?? prebufferedQueue(info.header_info.body), decoder, memory);
        } else if (method_info.server_streaming) {
            *hash<auto> request = readRequestOrSendError(info, sock, stream_id, io_wake, inbound, decoder, memory,
                deadline);
            if (!exists request) {
                return grpcResponseInfo();
            }
            handleServerStream(sock, stream_id, handler, method_info, metadata,
                request, deadline, io_wake);
        } else if (method_info.client_streaming) {
            # Client-streaming also benefits from live mode — handler can
            # process messages as they arrive rather than waiting for
            # END_STREAM — but the contract is a single response after the
            # handler returns, so writes don't need to interleave with reads.
            handleClientStreamLive(sock, stream_id, handler, method_info,
                metadata, deadline, io_wake, inbound ?? prebufferedQueue(info.header_info.body), decoder, memory);
        } else {
            *hash<auto> request = readRequestOrSendError(info, sock, stream_id, io_wake, inbound, decoder, memory,
                deadline);
            if (!exists request) {
                return grpcResponseInfo();
            }
            handleUnary(sock, stream_id, handler, method_info, metadata,
                request, deadline, io_wake);
        }
        return grpcResponseInfo();
    }

    #! Idle timeout — just close the socket, no pool reuse for gRPC connections
    onIdleTimeout(Socket sock, *HttpServer::HttpListenerInterface listener, hash<auto> cx) {
        try { sock.close(); } catch () {}
    }

    #! I/O error — log and close
    onError(Socket sock, hash<ExceptionInfo> ex,
            *HttpServer::HttpListenerInterface listener, *hash<auto> cx) {
        try { sock.close(); } catch () {}
    }

    #! SSE disconnect — not applicable to gRPC
    onSseDisconnect(Socket sock, *HttpServer::HttpListenerInterface listener, hash<auto> cx) {
    }

    #! WebSocket frame — not applicable to gRPC
    onWebSocketFrame(Socket sock, hash<WebSocketFrameInfo> frame,
            *HttpServer::HttpListenerInterface listener, hash<auto> cx) {
    }

    #! WebSocket close — not applicable to gRPC
    onWebSocketClose(Socket sock, int code, string reason,
            *HttpServer::HttpListenerInterface listener, hash<auto> cx) {
    }

    # =========================================================================
    # Internal helpers
    # =========================================================================

    #! Creates the HTTP async I/O controller that drives the listeners of the server
    private HttpServerAsyncIo::HttpAsyncSocketIoController createController(
            AsyncSocketIo::AsyncSocketIoController ctrl) {
        return new HttpServerAsyncIo::HttpAsyncSocketIoController(ctrl);
    }

    #! Default HttpRequestResultInfo for a gRPC response already sent via
    #! AsyncHttp2ServerStream (or via sendGrpcError).  The controller must not
    #! try to synthesize any further response on our behalf.
    private hash<HttpRequestResultInfo> grpcResponseInfo() {
        return <HttpRequestResultInfo>{
            "dedicated": True,
            "close": False,
            "return_to_idle": True,
        };
    }

    #! Extract gRPC application metadata from H2 request headers
    private hash<string, string> extractMetadata(hash<auto> hdr) {
        hash<string, string> m();
        map m{$1.key} = $1.value.toString(),
            hdr.pairIterator(),
            $1.key !~ /^:/ && $1.key != "content-type" && $1.key != "te";
        return m;
    }

    #! Parse grpc-timeout (in @a metadata); strip it and return an absolute deadline
    private *date parseDeadline(reference<hash<string, string>> metadata) {
        if (!metadata."grpc-timeout") {
            return NOTHING;
        }
        *int timeout_ms = GrpcHelper::parseTimeout(metadata."grpc-timeout");
        remove metadata."grpc-timeout";
        # a timeout of less than a millisecond is a deadline that has passed, not a call without a deadline
        return exists timeout_ms ? now_us() + milliseconds(min(timeout_ms, LongestCallTimeout)) : NOTHING;
    }

    #! Split <tt>/&lt;full_service&gt;/&lt;method&gt;</tt> and resolve to a handler+method_info pair
    private *hash<auto> resolveRoute(string path) {
        *list<string> parts = path.split("/");
        if (!parts || parts.size() < 3) {
            return NOTHING;
        }
        string full_service = parts[1];
        string method_name = parts[2];
        string service_name = full_service;
        int dot_pos = full_service.rfind(".");
        if (dot_pos >= 0) {
            service_name = full_service.substr(dot_pos + 1);
        }
        string handler_key = service_name + "/" + method_name;
        *hash<ProtobufMethodInfo> mi = m_method_info{handler_key};
        if (!mi) {
            return NOTHING;
        }
        return {"handler_key": handler_key, "method_info": mi};
    }

    #! Counts the end of a call
    private callEnded() {
        AutoLock al(m_call_lck);
        --m_calls;
    }

    #! Calls the \c authorize option of the server
    /** @param path the full path of the method, or the path of the request if there is no such method

        @return @ref False if the call was refused and a gRPC error response has been sent
    */
    private bool authorizeCall(string path, hash<string, string> metadata, Socket sock, int stream_id,
            *code<nothing()> io_wake) {
        if (!m_opts.authorize) {
            return True;
        }
        try {
            m_opts.authorize(path, metadata);
            return True;
        } catch (hash<ExceptionInfo> ex) {
            int status = exceptionToStatusCode(ex.err);
            # the text of an unexpected error is not for a client that is not authorized
            sendGrpcError(sock, stream_id, status, status == GRPC_STATUS_INTERNAL
                ? "the authorization of the call failed"
                : sprintf("%s: %s", ex.err, ex.desc), io_wake);
            return False;
        }
    }

    #! Registers a queue for one chunk of the data of a request
    /** @return the queue, or @ref nothing if the request is already complete
    */
    private *Queue registerInboundQueue(hash<HttpConnectionInfo> info) {
        if (info.header_info.headers_end_stream || info.header_info.body
            || !info.header_info.register_body_queue) {
            return NOTHING;
        }
        Queue rv(1);
        info.header_info.register_body_queue(rv);
        return rv;
    }

    #! Reads and decodes the request of a unary or server-streaming call, or sends the call's error response
    /** @return the request, or @ref nothing if it cannot be used and a gRPC error response has been sent; a body or
        message over a limit is answered with \c RESOURCE_EXHAUSTED
    */
    private *hash<auto> readRequestOrSendError(hash<HttpConnectionInfo> info, Socket sock, int stream_id,
            *code<nothing()> io_wake, *Queue inbound, GrpcMessageDecoder decoder, GrpcCallMemory memory,
            *date deadline) {
        try {
            binary body = extractBody(info, inbound, memory, deadline);
            if (!body) {
                return {};
            }
            hash<auto> unframed = GrpcHelper::unframeMessage(body);
            if (unframed.compressed) {
                throw "GRPC-UNIMPLEMENTED", "compressed messages are not supported";
            }
            remove body;
            return decoder.decode(unframed.data, memory);
        } catch (hash<ExceptionInfo> ex) {
            sendGrpcError(sock, stream_id, exceptionToStatusCode(ex.err), sprintf("%s: %s", ex.err, ex.desc),
                io_wake);
        }
    }

    #! Collect the request body from HttpConnectionInfo
    /** Three cases:
        - HEADERS had END_STREAM (no body) → return empty
        - HttpServerAsyncIo pre-buffered the body (non-streaming dispatch) →
          return @c header_info.body as-is
        - Streaming dispatch (gRPC's typical shape: END_STREAM on DATA) →
          register a Qore Queue via @c header_info.register_body_queue,
          consume DATA payloads from it until the I/O thread pushes the
          @c NOTHING end-of-stream sentinel.  All I/O runs on the I/O thread;
          the handler only @c Queue::get(timeout)s.

        The body is limited by the \c max_request_body_size and \c max_message_size server options as it is read, and
        it ends with the first message.

        @param info the request
        @param inbound the queue that is registered for the data of the request; if it is missing, one is registered
        @param memory the memory of the call, set to the size of the body as it is read
        @param deadline the deadline of the call, if it has one

        @throw HTTP-BODY-TOO-LARGE the body exceeded the request body size limit of the HTTP/2 listener
        @throw GRPC-RESOURCE-EXHAUSTED the body exceeds the \c max_request_body_size server option, or its message
        exceeds the \c max_message_size server option, or the server has no memory for it
        @throw GRPC-INVALID-ARGUMENT there is more data than one message
        @throw GRPC-DEADLINE-EXCEEDED the body is not complete at the deadline of the call or after the time of the
        \c max_request_time server option, or no data arrived for @ref MaxRequestDataWait
    */
    private binary extractBody(hash<HttpConnectionInfo> info, *Queue inbound, *GrpcCallMemory memory,
            *date deadline) {
        *auto body = info.header_info.body;
        if (exists body && body) {
            binary bin = body.typeCode() == NT_BINARY ? body : binary(body);
            checkRequestBody(bin);
            if (memory) {
                memory.set(bin.size());
            }
            return bin;
        }
        if (info.header_info.headers_end_stream) {
            return binary();
        }

        # Streaming body dispatch: drive it through the inbound Queue so no
        # handler-thread socket reads happen.  register_body_queue drains any
        # already-buffered DATA frames into the Queue and wakes the I/O
        # thread to pull more.
        *Queue body_queue = inbound ?? registerInboundQueue(info);
        if (!body_queue) {
            # Should not happen for body_streaming dispatches, but be defensive
            throw "GRPC-SERVER-ERROR",
                "body_streaming dispatch missing register_body_queue closure "
                "(HttpServerAsyncIo >= 1.1 required)";
        }

        if (m_max_request_time > 0) {
            date end = now_us() + milliseconds(m_max_request_time);
            if (!deadline || end < deadline) {
                deadline = end;
            }
        }

        binary out = binary();
        while (True) {
            auto v = getRequestData(body_queue, deadline);
            if (v instanceof binary) {
                try {
                    if (memory) {
                        memory.set(out.size() + v.size());
                    }
                    out += v;
                    checkRequestBody(out);
                } catch (hash<ExceptionInfo> ex) {
                    # stop the body read: the I/O thread discards the rest of the body instead of queuing it
                    body_queue.setError(ex.err, ex.desc);
                    rethrow;
                }
                continue;
            }
            if (v.typeCode() == NT_HASH) {
                # the body exceeded the request body size limit of the listener (HTTP-BODY-TOO-LARGE); the part
                # received is not the complete body
                throw v.err, v.desc;
            }
            # NOTHING sentinel → END_STREAM observed by I/O thread
            break;
        }
        return out;
    }

    #! Returns the next part of a request body, or @ref nothing at its end
    /** @throw GRPC-DEADLINE-EXCEEDED the part did not arrive in time; the I/O thread discards the rest of the body
    */
    private auto getRequestData(Queue body_queue, *date deadline) {
        int wait_ms = MaxRequestDataWait;
        if (deadline) {
            # rounded up, so that the wait does not end before the deadline
            wait_ms = min(wait_ms, ((deadline - now_us()).durationMicroseconds() + 999) / 1000);
        }
        try {
            # a queue does not wait with a time of 0, but forever
            if (wait_ms > 0) {
                return body_queue.get(milliseconds(wait_ms));
            }
        } catch (hash<ExceptionInfo> ex) {
            if (ex.err != "QUEUE-TIMEOUT") {
                rethrow;
            }
        }
        string desc = "the request did not arrive in time";
        body_queue.setError("GRPC-DEADLINE-EXCEEDED", desc);
        throw "GRPC-DEADLINE-EXCEEDED", desc;
    }

    #! Checks a request body read so far against the size limits of the server
    /** @throw GRPC-RESOURCE-EXHAUSTED the body exceeds the \c max_request_body_size server option, or its first
        message exceeds the \c max_message_size server option
        @throw GRPC-INVALID-ARGUMENT there is more data than one message
    */
    private checkRequestBody(binary body) {
        if (m_opts.max_request_body_size > 0 && body.size() > m_opts.max_request_body_size) {
            throw "GRPC-RESOURCE-EXHAUSTED", sprintf("the request body exceeds the maximum request body size of %d "
                "bytes", m_opts.max_request_body_size);
        }
        if (body.size() >= 5) {
            int len = (body[1] << 24) | (body[2] << 16) | (body[3] << 8) | body[4];
            if (m_max_message_size > 0 && len > m_max_message_size) {
                throw "GRPC-RESOURCE-EXHAUSTED", sprintf("received a message of %d bytes, larger than the "
                    "maximum message size of %d bytes", len, m_max_message_size);
            }
            if (body.size() > len + 5) {
                throw "GRPC-INVALID-ARGUMENT", sprintf("the request has more data than its message of %d bytes",
                    len);
            }
        }
    }

    #! Build a Queue for stream inbound data (server-streaming doesn't use it,
    #! but AsyncHttp2ServerStream's constructor requires one).  A max=-1 Queue
    #! is safe because nothing will ever be pushed to it — the server-streaming
    #! dispatch consumes the request body out-of-band.
    private Queue makeServerStreamingInboundPlaceholder() {
        return new Queue(-1);
    }

    #! Drive the server-streaming dispatch: decode single request →
    #! create GrpcServerStream(async-mode) → handler writes N messages →
    #! send final trailers (with grpc-status + handler's trailing metadata).
    private handleServerStream(Socket client, int stream_id, code handler,
            hash<ProtobufMethodInfo> method_info, hash<string, string> metadata,
            hash<auto> request_body, *date deadline, *code<nothing()> io_wake) {
        # Build the async stream handle and hand it to GrpcServerStream's
        # async-mode constructor so handlers using stream.write() route
        # through the *Async Socket methods.  io_wake (provided by
        # HttpServerAsyncIo in header_info) is required for the I/O thread
        # to flush pending DATA/HEADERS promptly — without it, frames sit in
        # the nghttp2 outbound buffer until the next scheduled controller tick.
        AsyncSocketIo::AsyncHttp2ServerStream async_stream(
            client, stream_id, makeServerStreamingInboundPlaceholder(), io_wake);
        GrpcServerStream stream(async_stream, m_schema,
            method_info.input_type, method_info.output_type, metadata);

        int status_code = GRPC_STATUS_OK;
        string status_message = "OK";

        try {
            handler(request_body, stream, metadata);
        } catch (hash<ExceptionInfo> ex) {
            status_code = exceptionToStatusCode(ex.err);
            status_message = sprintf("%s: %s", ex.err, ex.desc);
        }

        # Deadline check after handler returns
        if (status_code == GRPC_STATUS_OK && deadline && now_us() > deadline) {
            status_code = GRPC_STATUS_DEADLINE_EXCEEDED;
            status_message = "deadline exceeded";
        }

        # Ensure HEADERS went out even for an empty stream (trailers require
        # initial HEADERS on the wire per gRPC).  Then send trailers with the
        # status + any trailing metadata the handler accumulated.
        stream.ensureHeadersSent();
        hash<string, string> trailers = stream.getTrailingMetadata();
        trailers."grpc-status" = string(status_code);
        trailers."grpc-message" = GrpcHelper::encodeStatusMessage(status_message);
        client.sendHttp2Trailers(stream_id, trailers);
        if (io_wake) {
            io_wake();
        }
    }

    #! Returns a queue with the complete data of a request, for live-mode client-streaming / bidi
    /** Used if the request was complete when it was dispatched, so that no queue is registered for it
    */
    private Queue prebufferedQueue(*auto body) {
        Queue q(-1);
        if (exists body && body) {
            q.push(body.typeCode() == NT_BINARY ? body : binary(body));
        }
        q.push(NOTHING);
        return q;
    }

    #! Drive client-streaming in live mode: handler runs immediately, reads
    #! inbound messages from the Queue as they arrive, returns a single
    #! response → encode → send headers + DATA + trailers.
    /** Handler signature: \c hash<auto> sub(GrpcServerStream stream,
        hash<string, string> metadata)
    */
    private handleClientStreamLive(Socket client, int stream_id, code handler,
            hash<ProtobufMethodInfo> method_info, hash<string, string> metadata,
            *date deadline, *code<nothing()> io_wake,
            Queue inbound, GrpcMessageDecoder decoder, GrpcCallMemory memory) {
        AsyncSocketIo::AsyncHttp2ServerStream async_stream(
            client, stream_id, inbound, io_wake);
        GrpcServerStream stream(async_stream, inbound, m_schema,
            method_info.input_type, method_info.output_type, metadata,
            m_max_message_size);
        stream.setLimits(decoder, memory, deadline);

        hash<auto> response_body;
        try {
            response_body = handler(stream, metadata);
        } catch (hash<ExceptionInfo> ex) {
            sendGrpcError(client, stream_id, exceptionToStatusCode(ex.err),
                sprintf("%s: %s", ex.err, ex.desc), io_wake);
            return;
        }

        if (deadline && now_us() > deadline) {
            sendGrpcError(client, stream_id, GRPC_STATUS_DEADLINE_EXCEEDED,
                "deadline exceeded", io_wake);
            return;
        }

        binary encoded = m_schema.encode(method_info.output_type, response_body);
        binary framed = GrpcHelper::frameMessage(encoded);
        hash<string, string> trailers = stream.getTrailingMetadata();
        trailers."grpc-status" = string(GRPC_STATUS_OK);
        trailers."grpc-message" = "OK";

        client.submitHttp2StreamingResponseHeaders(stream_id, 200,
            {"content-type": "application/grpc+proto"});
        client.sendHttp2StreamData(stream_id, framed, False);
        client.sendHttp2Trailers(stream_id, trailers);
        if (io_wake) {
            io_wake();
        }
    }

    #! Drive bidirectional-streaming in live mode — true gRPC bidi
    /** Handler runs immediately.  Its @c stream.read() pulls binary DATA
        chunks from the inbound Queue as they arrive (the I/O thread pushes
        one @ref binary per HTTP/2 DATA frame) and parses gRPC frames
        incrementally; its @c stream.write() enqueues responses via the
        @c *Async Socket methods and wakes the I/O thread to flush.  Reads
        and writes interleave freely — the classic echo / streaming
        request-response pattern works.

        Handler signature: \c sub(GrpcServerStream stream,
        hash<string, string> metadata)
    */
    private handleBidiStreamLive(Socket client, int stream_id, code handler,
            hash<ProtobufMethodInfo> method_info, hash<string, string> metadata,
            *date deadline, *code<nothing()> io_wake,
            Queue inbound, GrpcMessageDecoder decoder, GrpcCallMemory memory) {
        AsyncSocketIo::AsyncHttp2ServerStream async_stream(
            client, stream_id, inbound, io_wake);
        GrpcServerStream stream(async_stream, inbound, m_schema,
            method_info.input_type, method_info.output_type, metadata,
            m_max_message_size);
        stream.setLimits(decoder, memory, deadline);

        int status_code = GRPC_STATUS_OK;
        string status_message = "OK";

        try {
            handler(stream, metadata);
        } catch (hash<ExceptionInfo> ex) {
            status_code = exceptionToStatusCode(ex.err);
            status_message = sprintf("%s: %s", ex.err, ex.desc);
        }

        if (status_code == GRPC_STATUS_OK && deadline && now_us() > deadline) {
            status_code = GRPC_STATUS_DEADLINE_EXCEEDED;
            status_message = "deadline exceeded";
        }

        stream.ensureHeadersSent();
        hash<string, string> trailers = stream.getTrailingMetadata();
        trailers."grpc-status" = string(status_code);
        trailers."grpc-message" = GrpcHelper::encodeStatusMessage(status_message);
        client.sendHttp2Trailers(stream_id, trailers);
        if (io_wake) {
            io_wake();
        }
    }

    #! Drive the unary dispatch: decode → handler → encode → send via AsyncHttp2ServerStream
    private handleUnary(Socket client, int stream_id, code handler,
            hash<ProtobufMethodInfo> method_info, hash<string, string> metadata,
            hash<auto> request_body, *date deadline, *code<nothing()> io_wake) {
        hash<auto> response_body;
        try {
            response_body = handler(request_body, metadata);
        } catch (hash<ExceptionInfo> ex) {
            sendGrpcError(client, stream_id, exceptionToStatusCode(ex.err),
                sprintf("%s: %s", ex.err, ex.desc), io_wake);
            return;
        }

        if (deadline && now_us() > deadline) {
            sendGrpcError(client, stream_id, GRPC_STATUS_DEADLINE_EXCEEDED,
                "deadline exceeded", io_wake);
            return;
        }

        binary encoded = m_schema.encode(method_info.output_type, response_body);
        binary framed = GrpcHelper::frameMessage(encoded);

        # Writes go through the new async C++ methods — no priv->m acquisition
        # on this handler thread.  io_wake signals the I/O thread to flush
        # the pending DATA and trailer frames; without the final wake the
        # response can sit in nghttp2's outbound buffer until the next tick.
        client.submitHttp2StreamingResponseHeaders(stream_id, 200,
            {"content-type": "application/grpc+proto"});
        client.sendHttp2StreamData(stream_id, framed, False);
        client.sendHttp2Trailers(stream_id, {
            "grpc-status": string(GRPC_STATUS_OK),
            "grpc-message": "OK",
        });
        if (io_wake) {
            io_wake();
        }
    }

    #! Trailers-only error response for gRPC failures
    private sendGrpcError(Socket client, int stream_id, int status_code,
            string message, *code<nothing()> io_wake) {
        client.submitHttp2StreamingResponseHeaders(stream_id, 200,
            {"content-type": "application/grpc+proto"});
        client.sendHttp2Trailers(stream_id, {
            "grpc-status": string(status_code),
            "grpc-message": GrpcHelper::encodeStatusMessage(message),
        });
        if (io_wake) {
            io_wake();
        }
    }

    #! Map a Qore exception err-string to a gRPC status code
    private int exceptionToStatusCode(string err) {
        switch (err) {
            case "GRPC-CANCELLED":
                return GRPC_STATUS_CANCELLED;
            case "GRPC-UNKNOWN":
                return GRPC_STATUS_UNKNOWN;
            case "GRPC-INVALID-ARGUMENT":
                return GRPC_STATUS_INVALID_ARGUMENT;
            case "GRPC-DEADLINE-EXCEEDED":
            case "GRPC-TIMEOUT":
            case "FUTURE-TIMEOUT":
                return GRPC_STATUS_DEADLINE_EXCEEDED;
            case "GRPC-NOT-FOUND":
                return GRPC_STATUS_NOT_FOUND;
            case "GRPC-ALREADY-EXISTS":
                return GRPC_STATUS_ALREADY_EXISTS;
            case "GRPC-PERMISSION-DENIED":
                return GRPC_STATUS_PERMISSION_DENIED;
            case "GRPC-RESOURCE-EXHAUSTED":
            case "HTTP-BODY-TOO-LARGE":
                return GRPC_STATUS_RESOURCE_EXHAUSTED;
            case "GRPC-FAILED-PRECONDITION":
                return GRPC_STATUS_FAILED_PRECONDITION;
            case "GRPC-ABORTED":
                return GRPC_STATUS_ABORTED;
            case "GRPC-OUT-OF-RANGE":
                return GRPC_STATUS_OUT_OF_RANGE;
            case "GRPC-UNIMPLEMENTED":
                return GRPC_STATUS_UNIMPLEMENTED;
            case "GRPC-INTERNAL":
                return GRPC_STATUS_INTERNAL;
            case "GRPC-UNAVAILABLE":
                return GRPC_STATUS_UNAVAILABLE;
            case "GRPC-DATA-LOSS":
                return GRPC_STATUS_DATA_LOSS;
            case "GRPC-UNAUTHENTICATED":
                return GRPC_STATUS_UNAUTHENTICATED;
            default:
                return GRPC_STATUS_INTERNAL;
        }
    }
}

} # namespace Grpc
