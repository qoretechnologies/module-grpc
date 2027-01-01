# -*- mode: qore; indent-tabs-mode: nil -*-
#! @file ArrowFlightConnection.qc ArrowFlightConnection class for Flight connections

/*  ArrowFlightConnection.qc Copyright 2026 Qore Technologies, s.r.o.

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

#! Contains all public definitions in the ArrowFlightDataProvider module
public namespace ArrowFlightDataProvider {

#! Connection class for Arrow Flight services
/** Supports \c flight:// (plaintext h2c) and \c flights:// (TLS) URL schemes.
    The URL is automatically converted to the appropriate \c http:// or \c https://
    scheme for the underlying HTTP/2 transport.
*/
public class ArrowFlightConnection inherits ConnectionProvider::AbstractConnectionWithInfo {
    #! Returns the functional domains of the connection's clients (qoretechnologies/qore#7095)
    /** The clients connect to an Arrow Flight server
    */
    private final int getConnectionDomainsImpl() {
        return DOM_NETWORK;
    }

    public {
        #! The TLS client options of the connection, with the names and the meaning of the HTTP connection schemes
        const TlsOptions = ("ssl_ca_cert_data", "ssl_ca_file", "ssl_ca_path", "ssl_cert_data", "ssl_cert_path",
            "ssl_key_data", "ssl_key_password", "ssl_key_path", "ssl_pinned_cert", "ssl_trust_store",
            "ssl_verify_cert");

        #! Connection scheme info
        const ConnectionScheme = ConnectionProvider::connection_scheme_presentation("ArrowFlightDataProvider",
            "ArrowFlightConnection", "en", <ConnectionSchemeInfo>{
            "display_name": "Arrow Flight Connection",
            "short_desc": "A connection to an Arrow Flight server",
            "desc": "A connection to an Arrow Flight server for high-performance columnar "
                "data exchange using Apache Arrow IPC format",
            "cls": Class::forName("ArrowFlightDataProvider::ArrowFlightConnection"),
            "schemes": {
                "flight": True,
                "flights": True,
            },
            "base_scheme_map": {
                "flight": "http",
                "flights": "https",
            },
            "options": {
                "max_message_size": <ConnectionOptionInfo>{
                    "display_name": "Max message size",
                    "short_desc": "The maximum size of a response message received",
                    "type": "int",
                    "desc": "The maximum size in bytes of one response message received from the server; `0` (the "
                        "default) means no limit.\n\n"
                        "A larger message ends the call with the `RESOURCE_EXHAUSTED` status, so a huge message cannot "
                        "exhaust memory; this limit also applies to streaming calls.",
                },
                "max_response_body_size": <ConnectionOptionInfo>{
                    "display_name": "Max response body size",
                    "short_desc": "The maximum size of a unary response body received into memory",
                    "type": "int",
                    "desc": "The maximum size in bytes of the response body of a unary call, which is received into "
                        "memory completely before it is decoded; `0` (the default) means no limit.\n\n"
                        "A larger response ends the call with the `RESOURCE_EXHAUSTED` status.  The response of a "
                        "streaming call is received one message at a time and is limited by `max_message_size` instead.",
                },
                "arrow_max_uncompressed_size": <ConnectionOptionInfo>{
                    "display_name": "Max Arrow uncompressed size",
                    "short_desc": "The maximum size of the uncompressed data of a record batch received",
                    "type": "int",
                    "desc": "The maximum size in bytes of the uncompressed data of one compressed Arrow record batch "
                        "received from the server; `0` means no limit; the default is `1073741824` (1 GiB).\n\n"
                        "A larger record batch raises an `ARROW-IPC-ERROR` exception.",
                },
                "arrow_max_converted_size": <ConnectionOptionInfo>{
                    "display_name": "Max Arrow converted size",
                    "short_desc": "The maximum size of the values converted from a record batch received",
                    "type": "int",
                    "desc": "The maximum estimated size in bytes of the values that are made from one Arrow "
                        "record batch received from the server; `0` means no limit; the default is `2147483648` "
                        "(2 GiB).\n\n"
                        "A record batch whose values need more raises an `ARROW-IPC-ERROR` exception.",
                },
                "timeout_ms": <ConnectionOptionInfo>{
                    "display_name": "Timeout",
                    "short_desc": "Default call timeout in milliseconds",
                    "type": "int",
                    "desc": "The default timeout for Arrow Flight calls in milliseconds",
                    "default_value": 30000,
                },
            } + HttpConnection::ConnectionScheme.options{TlsOptions},
        });
    }

    #! Creates the ArrowFlightConnection object
    /** @param name the connection name
        @param description connection description
        @param url the connection URL (flight:// or flights://)
        @param attributes optional connection attributes
        @param options connection options
    */
    constructor(string name, string description, string url, hash<auto> attributes = {},
            hash<auto> options = {})
            : AbstractConnectionWithInfo(name, description, url, attributes, options) {
    }

    #! Creates the ArrowFlightConnection object from a config hash
    /** @param config connection configuration hash
        @param attr optional connection attributes
    */
    constructor(hash<auto> config, *hash<auto> attr) : AbstractConnectionWithInfo(config, attr) {
    }

    #! Returns an ArrowFlightDataProvider for this connection
    /** @return an ArrowFlightDataProvider configured with this connection's URL and options

        @throw PERMISSION-DENIED the calling code was lent the connection and is restricted from a functional domain
        of the connection, and the connection's URL or options are not the ones that its creator gave (see
        @ref grpcdplent)
    */
    DataProvider::AbstractDataProvider getDataProvider() {
        # the data provider is created from the connection's public members, which restricted code that was lent the
        # connection can change: for such code, it is created from a private copy with its creator's members, once
        # they were checked (module-grpc#16)
        return cast<ArrowFlightConnection>(getLentDataProviderSource()).getDataProviderIntern();
    }

    #! Returns an ArrowFlightDataProvider created from the members of this object
    private:internal ArrowFlightDataProvider getDataProviderIntern() {
        string http_url = getHttpUrl();

        hash<auto!> provider_opts({
            "url": http_url,
        });
        if (self.opts.timeout_ms) {
            provider_opts.timeout_ms = self.opts.timeout_ms;
        }
        # the size limits are those of the connection's channels, also if a subclass overrides getChannelOptions()
        hash<GrpcChannelOptions> channel_opts = getChannelOptions();
        foreach string opt in (("max_message_size", "max_response_body_size")) {
            if (exists channel_opts{opt}) {
                provider_opts{opt} = channel_opts{opt};
            }
        }
        *hash<ArrowReadOptions> read_options = channel_opts.arrow_read_options;
        foreach string opt in (("max_uncompressed_size", "max_converted_size")) {
            if (exists read_options{opt}) {
                provider_opts{"arrow_" + opt} = read_options{opt};
            }
        }
        *hash<auto> tls_options = self.opts{TlsOptions};
        if (tls_options) {
            provider_opts.tls_options = tls_options;
        }
        return new ArrowFlightDataProvider(provider_opts);
    }

    #! Returns \c "flight"
    string getType() {
        return "flight";
    }

    #! Returns the ConnectionSchemeInfo for this connection
    private hash<ConnectionSchemeInfo> getConnectionSchemeInfoImpl() {
        return ConnectionScheme;
    }

    #! Returns the underlying connection object
    /** @param connect if True, the connection should be established
        @param rtopts runtime options

        @return a GrpcChannel object for this connection
    */
    private GrpcChannel getImpl(bool connect = True, *hash<auto> rtopts) {
        return new GrpcChannel(getHttpUrl(), getChannelOptions(),
            HttpConnection::getAsyncTlsManagerOptions(self.opts{TlsOptions}));
    }

    #! Pings the server: makes an HTTP/2 connection to it
    /** Code restricted from the \c NETWORK functional domain that was lent the connection cannot create the HTTP/2
        connection manager of the ping's channel: it is refused before the ping, so that the refusal does not change
        the state of the connection (\c up and \c status) for its other users

        @param ping_flags see @ref ConnectionProvider::AbstractConnection::ping() "AbstractConnection::ping()"

        @return see @ref ConnectionProvider::AbstractConnection::ping() "AbstractConnection::ping()"

        @throw PERMISSION-DENIED the calling code is restricted from the \c NETWORK functional domain
    */
    hash<PingInfo> ping(int ping_flags = 0) {
        if (SandboxManager::isLentToRestricted(DOM_NETWORK)) {
            throw "PERMISSION-DENIED", sprintf("connection %y: the calling code is restricted from the NETWORK "
                "functional domain and cannot create the HTTP/2 connection manager of a ping", name);
        }
        return AbstractConnectionWithInfo::ping(ping_flags);
    }

    #! Pings the server: makes an HTTP/2 connection to it
    /** A stream is acquired on a new channel, and the ping waits until its connection is ready for requests or
        fails; an error is thrown, so that the ping reports it and marks the connection down

        @throw HTTPCLIENT-CONNECT-ERROR the connection to the server cannot be made
        @throw GRPC-PING-ERROR the connection was not ready within the timeout of the connection (\c timeout_ms)
    */
    private pingImpl() {
        # the channel is created by get(): for restricted code that was lent the connection, from a private copy
        # with its creator's members (module-grpc#17)
        GrpcChannel ch = get(False);
        on_exit ch.shutdown();
        # acquiring a stream starts the connection; a connection error is raised when it is waited for
        # the timeout of the connection's calls; 0 (or no valid value) is the default, as for the data provider
        softint timeout_ms = opts.timeout_ms;
        if (timeout_ms <= 0) {
            timeout_ms = 30000;
        }
        if (!ch.acquireStream().getConnectionView().waitForReady(timeout_ms)) {
            throw "GRPC-PING-ERROR", sprintf("the connection to %y was not ready within %d ms", ch.target(),
                timeout_ms);
        }
    }

    #! Returns the channel options for the size limits set in the connection options
    private hash<GrpcChannelOptions> getChannelOptions() {
        hash<GrpcChannelOptions> rv();
        if (self.opts.max_message_size) {
            rv.max_message_size = self.opts.max_message_size;
        }
        if (self.opts.max_response_body_size) {
            rv.max_response_body_size = self.opts.max_response_body_size;
        }
        # a value of 0 means no limit, so it is not the same as a missing value
        hash<ArrowReadOptions> read_options();
        if (exists self.opts.arrow_max_uncompressed_size) {
            read_options.max_uncompressed_size = self.opts.arrow_max_uncompressed_size;
        }
        if (exists self.opts.arrow_max_converted_size) {
            read_options.max_converted_size = self.opts.arrow_max_converted_size;
        }
        rv.arrow_read_options = read_options;
        return rv;
    }

    #! Converts flight:// to http:// and flights:// to https://
    private string getHttpUrl() {
        string http_url = url;
        if (http_url =~ /^flights:/) {
            http_url = regex_subst(http_url, "^flights:", "https:");
        } else if (http_url =~ /^flight:/) {
            http_url = regex_subst(http_url, "^flight:", "http:");
        }
        return http_url;
    }
}

} # namespace ArrowFlightDataProvider
