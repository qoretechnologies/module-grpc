# -*- mode: qore; indent-tabs-mode: nil -*-
#! @file SalesforcePubSubProto.qc vendored Pub/Sub API protocol definition

/*  SalesforcePubSubProto.qc Copyright 2026 Qore Technologies, s.r.o.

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

#! Contains all public definitions in the SalesforcePubSubDataProvider module
public namespace SalesforcePubSubDataProvider {

#! Provides the Salesforce Pub/Sub API protocol definition as a \c ProtobufSchema
/** The protocol definition is the upstream
    <a href="https://github.com/forcedotcom/pub-sub-api/blob/main/pubsub_api.proto">pubsub_api.proto</a>
    from \c forcedotcom/pub-sub-api, vendored verbatim into this module directory under its CC0-1.0 licence. The file is
    the reference that can be compared with the upstream one; the module uses its text in
    @ref PubSubProtoDefinition, so that it needs no access to the file system.

    @par Example:
    @code{.py}
ProtobufSchema schema = SalesforcePubSubProto::get();
GrpcClient client(channel, schema, "eventbus.v1.PubSub");
    @endcode
*/
public class SalesforcePubSubProto {
    public {
        #! The name of the vendored protocol definition file
        const ProtoFileName = "pubsub_api.proto";

        #! The fully-qualified name of the Pub/Sub service
        const ServiceName = "eventbus.v1.PubSub";

        #! The fully-qualified name of the replay preset enum
        const ReplayPresetEnum = "eventbus.v1.ReplayPreset";
    }

    private:internal {
        #! The replay preset name -> wire value map, set at the first use
        /** Set and read without a lock, which code that is stopped or reaches a limit of its sandbox could keep; two
            threads that need it first at the same time make the same map
        */
        static *hash<string, int> m_replay_presets;
    }

    #! Returns a new schema of the Pub/Sub protocol
    /** Each call parses the definition (well under a millisecond), so that every client has a schema of its own: an
        object belongs to the sandbox of the code that it is created for, so one schema for all callers would belong to
        the first one (<a href="https://github.com/qoretechnologies/qore/issues/10220">issue 10220</a>). Keep the
        returned object instead of calling this method for each message.

        @return the \c ProtobufSchema for the \c eventbus.v1 package
    */
    static ProtobufSchema get() {
        return ProtobufSchema::fromContent(PubSubProtoDefinition, ProtoFileName);
    }

    #! Returns the wire value of a \c ReplayPreset enum name
    /** The protobuf encoder accepts only integers for an enum field: given the enum's <b>name</b> it
        silently encodes \c 0 instead of raising an error, which for \c ReplayPreset would turn a
        \c CUSTOM replay position into \c LATEST and lose the replay resume without any diagnostic.
        Every preset therefore has to be resolved to its wire value before encoding, and it is
        resolved from the vendored schema rather than hardcoded so that it stays correct if
        upstream renumbers the enum.

        @param name the preset name; see @ref ReplayPresets

        @return the wire value of the preset

        @throw SALESFORCE-PUBSUB-ERROR the name is not a value of the \c ReplayPreset enum
    */
    static int getReplayPresetValue(string name) {
        *hash<string, int> known = m_replay_presets;
        hash<string, int> presets = known ?? SalesforcePubSubProto::get().enumValues(ReplayPresetEnum);
        if (!known) {
            m_replay_presets = presets;
        }
        if (!presets.hasKey(name)) {
            throw "SALESFORCE-PUBSUB-ERROR", sprintf("%y is not a value of the %y enum; expecting "
                "one of %y", name, ReplayPresetEnum, keys presets);
        }
        return presets{name};
    }
}

} # namespace SalesforcePubSubDataProvider
