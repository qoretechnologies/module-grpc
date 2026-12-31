# -*- mode: qore; indent-tabs-mode: nil -*-
#! @file GrpcChannel.qc gRPC channel (connection pool wrapper)

/*  GrpcChannel.qc Copyright 2026 Qore Technologies, s.r.o.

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

#! Represents a gRPC channel (connection pool) to a remote server
/** Wraps @ref HttpClientIo::HttpClientConnectionManager for HTTP/2 connection
    pooling and multiplexing.

    @par Example:
    @code{.py}
GrpcChannel channel("https://grpc.example.com:50051");
GrpcClient client(channel, schema, "MyService");
    @endcode
*/
public class GrpcChannel {
    public {
        #! The TLS options of a connection manager that the constructor takes in its \a tls_mgr_opts argument
        /** @since %GrpcUtil 1.4
        */
        const TlsManagerOptions = ("ssl_verify_mode", "accept_all_certs", "ssl_ca_file", "ssl_ca_path",
            "ssl_trust_store", "ssl_pinned_cert", "client_cert", "client_pk");
    }

    private {
        #! All verification modes together: SSL_VERIFY_PEER, SSL_VERIFY_FAIL_IF_NO_PEER_CERT, SSL_VERIFY_CLIENT_ONCE and
        #! the flag of OpenSSL for certificates that are asked for after the handshake
        const VerifyModeMax = 0xf;

        #! The TLS options of a connection manager that give CA certificates
        const CaManagerOptions = ("ssl_ca_file", "ssl_ca_path", "ssl_trust_store");

        #! Target URL (e.g., "https://localhost:50051")
        string m_target;
        #! Connection manager
        HttpClientIo::HttpClientConnectionManager m_mgr;
        #! The maximum size of a response message received; <= 0 means no limit
        int m_max_message_size = 0;
        #! The limits for Arrow record batches received
        *hash<ArrowReadOptions> m_arrow_read_options;
    }

    #! Create a new gRPC channel to the given target
    /** @param target the target URL (e.g., \c "https://localhost:50051" or \c "http://localhost:50051")
        @param opts optional channel options; the TLS options of \c opts.ssl for a target with TLS are:
        - \c root_certs: the chain of the server's certificate must end in one of these root CA certificates, which
          replace those of the system
        - \c client_cert and \c client_key: the certificate that the channel presents to a server that asks for one,
          and its private key
        - \c verify_mode: the verification of the server's certificate

        @param tls_mgr_opts the TLS options of the connection manager for a target with TLS, by the names of
        @ref HttpClientIo::HttpClientConnectionManagerOptions "HttpClientConnectionManagerOptions" (see
        @ref Grpc::GrpcChannel::TlsManagerOptions "TlsManagerOptions"), for example the result of
        \c ConnectionProvider::HttpConnection::getAsyncTlsManagerOptions(); other keys with the prefix \c ssl_ are
        refused, for example \c ssl_ca_cert_data, and all others are ignored; an option given here takes precedence
        over the same setting in \c opts.ssl, but CA certificates given in one of them cannot be used with a setting
        of the other one that does not verify the server

        @throw GRPC-SSL-OPTION-ERROR a TLS option cannot be applied: it applies only to a server (\c server_cert,
        \c server_key, \c require_client_auth), the target has no TLS, \c client_cert is given without \c client_key
        or the reverse, or they do not belong together, CA certificates are given with a setting that does not
        verify the server or both in \c root_certs and in \a tls_mgr_opts, \a tls_mgr_opts has a key with the prefix
        \c ssl_ that is not an option of the connection manager, or the first certificate of a text or a key is not
        valid

        @note For a target with TLS and no TLS verification configuration, the certificate and the host name of the
        server are verified as the process-wide TLS verification mode says, which verifies them by default (see
        @ref Qore::set_global_tls_verify_mode()).  Set \c opts.ssl.verify_mode to
        \c SSL_VERIFY_PEER to always verify the server against the system CA store, or
        \c opts.ssl.root_certs to require a certificate whose chain ends in one of the given root CA
        certificates.  \c SSL_VERIFY_NONE accepts all certificates, for a local test server; it must not be used
        against a production service.

        @note Verification is only as good as the trust store OpenSSL finds.  On a host whose
        OpenSSL was built with an \c OPENSSLDIR that holds no CA bundle, verification fails with
        \c "unable to get local issuer certificate" even for a valid certificate; \c "openssl
        version -d" reports the directory, and the \c SSL_CERT_FILE environment variable pointing
        at the system bundle is the override.

        @since %GrpcUtil 1.4 the server is verified by default, and \a tls_mgr_opts was added
    */
    constructor(string target, *hash<GrpcChannelOptions> opts, *hash<auto> tls_mgr_opts) {
        m_target = target;

        hash<HttpClientIo::HttpClientConnectionManagerOptions> mgr_opts({
            # gRPC requires HTTP/2; disable QUIC/HTTP/3 auto-negotiation
            "protocol": "h2",
        });

        if (GrpcChannel::hasTls(target)) {
            hash<auto> tls_opts = getTlsOptions(opts.ssl);
            GrpcChannel::checkManagerOptions(opts.ssl, tls_mgr_opts);
            if (exists tls_mgr_opts.ssl_verify_mode) {
                # it replaces SSL_VERIFY_NONE as well, which is applied with another option of the manager
                remove tls_opts.accept_all_certs;
            }
            mgr_opts += tls_opts + tls_mgr_opts{TlsManagerOptions};
        } else {
            GrpcChannel::checkUnusedOptions(opts.ssl, keys (opts.ssl ?? {}), "applies only to a target with TLS");
        }

        # a unary response body is limited as it is received
        if (opts.max_response_body_size > 0) {
            mgr_opts.max_response_body_size = opts.max_response_body_size;
        }
        m_max_message_size = opts.max_message_size ?? 0;
        m_arrow_read_options = opts.arrow_read_options;

        m_mgr = new HttpClientIo::HttpClientConnectionManager(mgr_opts);
    }

    #! Returns @ref True if the connections of a channel for the target use TLS
    /** A target without a scheme is reached with TLS, except a UNIX domain socket

        @param target the target of a channel

        @since %GrpcUtil 1.3
    */
    static bool hasTls(string target) {
        try {
            return HttpClientIo::HttpClientConnectionManager::getRequestScheme(parse_url(target)) == "https";
        } catch (hash<ExceptionInfo> ex) {
            # the first call reports that the target is not valid
            return target !~ /^http:/i;
        }
    }

    #! Refuses options that do not apply; an option that asks for nothing (an empty text or @ref False) is not used
    private static checkUnusedOptions(*hash<GrpcSslOptions> ssl, *list<string> names, string reason) {
        if (*string opt = (select names, ssl{$1}.val())[0]) {
            throw "GRPC-SSL-OPTION-ERROR", sprintf("the %y option %s", opt, reason);
        }
    }

    #! Refuses CA certificates that would not be used, and TLS options that the connection manager does not have
    /** They are not used if the options of the channel or of the manager do not verify the server, which every mode
        without \c SSL_VERIFY_PEER does, or if both name CA certificates, as the manager uses only one of them
    */
    private static checkManagerOptions(*hash<GrpcSslOptions> ssl, *hash<auto> tls_mgr_opts) {
        if (*string unknown = (select keys tls_mgr_opts, $1 =~ /^ssl_/ && exists tls_mgr_opts{$1}
            && !inlist($1, TlsManagerOptions))[0]) {
            throw "GRPC-SSL-OPTION-ERROR", sprintf("the connection manager has no option %y and would ignore it; "
                "CA certificates that are not in a file are given with the option \"ssl_trust_store\", and the "
                "verification of the server with \"ssl_verify_mode\"", unknown);
        }
        *int mode = tls_mgr_opts.ssl_verify_mode;
        *string opt = (select CaManagerOptions, exists tls_mgr_opts{$1})[0];
        if (exists ssl.root_certs) {
            if (tls_mgr_opts.accept_all_certs || (exists mode && !(mode & SSL_VERIFY_PEER))) {
                throw "GRPC-SSL-OPTION-ERROR", "the \"root_certs\" option cannot be used with connection manager "
                    "options that do not verify the server";
            }
            if (opt) {
                throw "GRPC-SSL-OPTION-ERROR", sprintf("the \"root_certs\" option cannot be used with the connection "
                    "manager option %y; only one of them would be used", opt);
            }
        } else if (opt) {
            if (exists ssl.verify_mode && !(ssl.verify_mode & SSL_VERIFY_PEER) && !exists mode
                && !tls_mgr_opts.accept_all_certs) {
                throw "GRPC-SSL-OPTION-ERROR", sprintf("the connection manager option %y cannot be used with a "
                    "\"verify_mode\" that does not verify the server", opt);
            }
        }
    }

    #! Returns the options of the connection manager for the TLS options of a channel
    /** Every option that is set is applied, or it is an error
    */
    private static hash<auto> getTlsOptions(*hash<GrpcSslOptions> ssl) {
        GrpcChannel::checkUnusedOptions(ssl, ("server_cert", "server_key", "require_client_auth"),
            "applies only to a secure port of a server");
        if (ssl.verify_mode < 0 || ssl.verify_mode > VerifyModeMax) {
            throw "GRPC-SSL-OPTION-ERROR", sprintf("the \"verify_mode\" option has the invalid value %d",
                ssl.verify_mode);
        }
        hash<auto> rv = {};
        if (exists ssl.root_certs) {
            if (exists ssl.verify_mode && !ssl.verify_mode) {
                throw "GRPC-SSL-OPTION-ERROR", "the \"root_certs\" option cannot be used with a \"verify_mode\" that "
                    "does not verify the server";
            }
            rv.ssl_trust_store = GrpcHelper::getTrustStore(ssl.root_certs);
            rv.ssl_verify_mode = (ssl.verify_mode ?? 0) | SSL_VERIFY_PEER;
        } else if (ssl.verify_mode) {
            rv.ssl_verify_mode = ssl.verify_mode;
        } else if (exists ssl.verify_mode) {
            # SSL_VERIFY_NONE: accept all certificates, for a test server; without a verification configuration, the
            # TLS verification mode of the process applies
            rv.accept_all_certs = True;
        }
        if (exists ssl.client_cert || exists ssl.client_key) {
            hash<auto> pair = GrpcHelper::getKeyPair(ssl.client_cert, ssl.client_key, "client_cert", "client_key");
            rv += {"client_cert": pair.cert, "client_pk": pair.key};
        }
        return rv;
    }

    #! Shut down the channel and close all connections
    /** Should be called when the channel is no longer needed.
    */
    shutdown() {
        m_mgr.closeAll();
    }

    #! Get the target URL
    /** @return the target URL
    */
    string target() {
        return m_target;
    }

    #! Returns the maximum size of a response message received on this channel
    /** @return the maximum size in bytes of a response message, as declared by its gRPC frame; <= 0 means no limit

        @see @ref Qore::Grpc::GrpcChannelOptions "GrpcChannelOptions" \c max_message_size
    */
    int getMaxMessageSize() {
        return m_max_message_size;
    }

    #! Returns the limits for Arrow record batches received on this channel
    /** @return the limits, or @ref nothing for the default limits

        @see @ref Qore::Grpc::GrpcChannelOptions "GrpcChannelOptions" \c arrow_read_options

        @since %GrpcUtil 1.6
    */
    *hash<ArrowReadOptions> getArrowReadOptions() {
        return m_arrow_read_options;
    }

    #! Acquire an HTTP/2 stream handle for a request
    /** @return a new stream handle from the connection pool
    */
    HttpClientIo::HttpClientStreamHandle acquireStream() {
        return m_mgr.acquireStream(m_target);
    }

    #! Get the underlying connection manager
    /** @return the @ref HttpClientIo::HttpClientConnectionManager "HttpClientConnectionManager"
        used by this channel
    */
    HttpClientIo::HttpClientConnectionManager getConnectionManager() {
        return m_mgr;
    }
}

} # namespace Grpc
