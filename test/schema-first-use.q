#!/usr/bin/env qore
# -*- mode: qore; indent-tabs-mode: nil -*-

# Copyright (C) 2026 Qore Technologies, s.r.o.

%modern

%requires qore >= 3.0
%prepend-module-path "${SCRIPT_DIR}/../qlib"
%requires GrpcUtil
%requires GrpcServerUtil
%requires SalesforcePubSubDataProvider

# schema-first-use.q <flight|server|pubsub> <who...>: uses a protocol schema of the modules in the given order; run by
# schema-first-use.qtest, which describes the names of the callers

#! The code of a sandbox
const Source = "
%modern
%requires GrpcUtil
%requires GrpcServerUtil
%requires SalesforcePubSubDataProvider
" + UseSource + "
int sub run(code c) {
    return c();
}
";

#! Code that makes a client or server and uses a schema; the same for the host and for the sandboxes
const UseSource = "
int sub use(string what) {
    switch (what) {
        case \"flight\": {
            ArrowFlightClient client(new GrpcChannel(\"grpc://127.0.0.1:1\"));
            return FlightProto::get().services()[0].methods.size();
        }
        case \"server\": {
            ArrowFlightServer server();
            return FlightProto::get().services()[0].methods.size();
        }
        case \"pubsub\": {
            SalesforcePubSubClient client({
                MetadataAccessToken: \"none\",
                MetadataInstanceUrl: \"http://127.0.0.1:1\",
                MetadataTenantId: \"none\",
            }, {\"url\": \"http://127.0.0.1:1\"});
            return SalesforcePubSubProto::get().services()[0].methods.size()
                + SalesforcePubSubProto::getReplayPresetValue(\"CUSTOM\");
        }
    }
    throw \"TEST-ERROR\", what;
}
";

string what = shift ARGV;

#! The host's code is a Program without a sandbox
Program host(PO_NEW_STYLE);
host.parse(Source, "host");
code host_use = int sub () { return host.callFunction("use", what); };
code build = SandboxManager::createTrustedBuildCall(host_use);

hash<string, Program> tenants;
map tenants{$1} = make_tenant($1), ("a", "b");

# a trusted build of the host that runs the code of the sandbox that calls it
hash<string, code> own_builds;
map own_builds{$1} = make_own_build($1), ("a", "b");

foreach string who in (ARGV) {
    try {
        int n;
        switch (who) {
            case "h": n = host_use(); break;
            case "a":
            case "b": n = tenants{who}.callFunction("use", what); break;
            case "ta":
            case "tb": n = tenants{who[1..]}.callFunction("run", build); break;
            case "oa":
            case "ob": n = tenants{who[1..]}.callFunction("run", own_builds{who[1..]}); break;
            default: throw "TEST-ERROR", who;
        }
        printf("<%s: %d>\n", who, n);
    } catch (hash<ExceptionInfo> ex) {
        printf("<%s: %s: %s>\n", who, ex.err, ex.desc);
    }
}

#! Returns a trusted build that runs the code of the given sandbox
code sub make_own_build(string name) {
    return SandboxManager::createTrustedBuildCall(int sub () { return tenants{name}.callFunction("use", what); });
}

#! Returns a Program with a sandbox of an isolation domain of its own that cannot read files
Program sub make_tenant(string name) {
    Program p(PO_NEW_STYLE);
    p.parse(Source, name);
    SandboxManager sm();
    sm.setIsolationDomain(name);
    sm.addFilesystemDeniedPath("/");
    p.setSandboxManager(sm);
    return p;
}
