/***
    This file is part of snapcast
    Copyright (C) 2014-2026  Johannes Pohl

    This program is free software: you can redistribute it and/or modify
    it under the terms of the GNU General Public License as published by
    the Free Software Foundation, either version 3 of the License, or
    (at your option) any later version.

    This program is distributed in the hope that it will be useful,
    but WITHOUT ANY WARRANTY; without even the implied warranty of
    MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
    GNU General Public License for more details.

    You should have received a copy of the GNU General Public License
    along with this program.  If not, see <http://www.gnu.org/licenses/>.
***/

#pragma once

// local headers
#include "authinfo.hpp"
#include "common/error_code.hpp"
#include "config.hpp"
#include "server_settings.hpp"
#include "streamreader/properties.hpp"

// 3rd party headers
#include <rfl.hpp>
#include <rfl/json.hpp>
#include <rfl/rpc.hpp>
#include <rfl/rpc/jsonrpc.hpp>

// standard headers
#include <array>
#include <cstdint>
#include <functional>
#include <optional>
#include <string>
#include <variant>
#include <vector>

namespace snapcast::rpc
{

// ============================================================================
// Reflected JSON-RPC 2.0 Request Parameter DTOs
// ============================================================================

struct IdParams { std::string id; };
struct VolumePatch { std::optional<uint16_t> percent; std::optional<bool> muted; };
struct ClientSetVolumeParams { std::string id; VolumePatch volume; };
struct ClientSetLatencyParams { std::string id; int latency = 0; };
struct ClientSetNameParams { std::string id; std::string name; };
struct GroupSetNameParams { std::string id; std::string name; };
struct GroupSetMuteParams { std::string id; bool mute = false; };
struct GroupSetStreamParams { std::string id; std::string stream_id; };
struct GroupSetClientsParams { std::string id; std::vector<std::string> clients; };
struct StreamSetPositionParams { float position = 0.0f; };
struct StreamSeekParams { float offset = 0.0f; };
struct StreamControlParams { std::string id; std::string command; std::optional<rfl::json::Raw> params; };
struct StreamSetPropertyParams { std::string id; std::string property; rfl::json::Raw value; };
struct StreamAddParams { std::string streamUri; };
struct ServerAuthenticateParams { std::string scheme; std::string param; };

// ============================================================================
// Reflected JSON-RPC 2.0 Model & Result DTOs
// ============================================================================

struct VolumeDto { bool muted = false; uint16_t percent = 100; };
struct HostDto { std::string arch; std::string ip; std::string mac; std::string name; std::string os; };
struct SnapclientDto { std::string name; int protocolVersion = 1; std::string version; };
struct SnapserverDto { int controlProtocolVersion = 1; std::string name; int protocolVersion = 1; std::string version; };
struct LastSeenDto { int64_t sec = 0; int64_t usec = 0; };
struct ClientConfigDto { size_t instance = 1; int32_t latency = 0; std::string name; VolumeDto volume; };

struct ClientDto
{
    ClientConfigDto config;
    bool connected = false;
    HostDto host;
    std::string id;
    LastSeenDto lastSeen;
    SnapclientDto snapclient;
};

struct GroupDto
{
    std::vector<ClientDto> clients;
    std::string id;
    bool muted = false;
    std::string name;
    std::string stream_id;
};

struct ServerHostDto { HostDto host; SnapserverDto snapserver; };
struct ServerStatusDto { std::vector<GroupDto> groups; ServerHostDto server; rfl::json::Raw streams; };

struct ClientStatusResult { ClientDto client; };
struct VolumeResult { VolumeDto volume; };
struct LatencyResult { int latency = 0; };
struct NameResult { std::string name; };
struct GroupStatusResult { GroupDto group; };
struct MuteResult { bool mute = false; };
struct StreamIdResult { std::string stream_id; };
struct ServerStatusResult { ServerStatusDto server; };
struct IdResult { std::string id; };
struct RpcVersionResult { int major = 23; int minor = 0; int patch = 0; };

struct RpcCommandParamDesc { std::string parameter; std::string description; std::string type; };

struct RpcCommandDesc
{
    std::string description;
    rfl::Rename<"return", std::optional<std::array<std::string, 2>>> return_val = std::nullopt;
    std::optional<std::vector<RpcCommandParamDesc>> parameters = std::nullopt;
};

struct RpcCommandRequires { bool authentication = true; bool authorization = true; };

struct RpcCommandInfo
{
    std::string method;
    bool hasPermission = false;
    rfl::Rename<"requires", RpcCommandRequires> req;
    RpcCommandDesc description;
};

struct GetRpcCommandsResult { std::vector<RpcCommandInfo> commands; };

// ============================================================================
// Reflected JSON-RPC 2.0 Outgoing Notification DTOs
// ============================================================================

struct ClientEventNotification { std::string id; ClientDto client; };
struct ClientVolumeChangedNotification { std::string id; VolumeDto volume; };
struct ClientLatencyChangedNotification { std::string id; int latency = 0; };
struct ClientNameChangedNotification { std::string id; std::string name; };
struct GroupNameChangedNotification { std::string id; std::string name; };
struct GroupMuteNotification { std::string id; bool mute = false; };
struct GroupStreamChangedNotification { std::string id; std::string stream_id; };
struct StreamUpdateNotification { std::string id; rfl::json::Raw stream; };
struct StreamPropertiesNotification { std::string id; rfl::json::Raw properties; };
struct ServerUpdateNotification { ServerStatusDto server; };

/// Convert Snapcast model objects into reflected JSON-RPC DTOs (zero nlohmann::json).
VolumeDto toVolumeDto(const Volume& volume);
ClientDto toClientDto(const ClientInfo& client);
GroupDto toGroupDto(const Group& group);
ServerStatusDto buildServerStatusDto(rfl::json::Raw streams);

// ============================================================================
// Declarative rfl::rpc::Procedure Contracts & API Group
// ============================================================================

using ClientGetStatusProc = rfl::rpc::Procedure<"Client.GetStatus", IdParams, ClientStatusResult>;
using ClientSetVolumeProc = rfl::rpc::Procedure<"Client.SetVolume", ClientSetVolumeParams, VolumeResult>;
using ClientSetLatencyProc = rfl::rpc::Procedure<"Client.SetLatency", ClientSetLatencyParams, LatencyResult>;
using ClientSetNameProc = rfl::rpc::Procedure<"Client.SetName", ClientSetNameParams, NameResult>;

using GroupGetStatusProc = rfl::rpc::Procedure<"Group.GetStatus", IdParams, GroupStatusResult>;
using GroupSetNameProc = rfl::rpc::Procedure<"Group.SetName", GroupSetNameParams, NameResult>;
using GroupSetMuteProc = rfl::rpc::Procedure<"Group.SetMute", GroupSetMuteParams, MuteResult>;
using GroupSetStreamProc = rfl::rpc::Procedure<"Group.SetStream", GroupSetStreamParams, StreamIdResult>;
using GroupSetClientsProc = rfl::rpc::Procedure<"Group.SetClients", GroupSetClientsParams, ServerStatusResult>;

using StreamControlProc = rfl::rpc::Procedure<"Stream.Control", StreamControlParams, std::string>;
using StreamSetPropertyProc = rfl::rpc::Procedure<"Stream.SetProperty", StreamSetPropertyParams, std::string>;
using StreamAddStreamProc = rfl::rpc::Procedure<"Stream.AddStream", StreamAddParams, IdResult>;
using StreamRemoveStreamProc = rfl::rpc::Procedure<"Stream.RemoveStream", IdParams, IdResult>;

using ServerGetRpcVersionProc = rfl::rpc::Procedure<"Server.GetRPCVersion", rfl::Nothing, RpcVersionResult>;
using ServerGetStatusProc = rfl::rpc::Procedure<"Server.GetStatus", rfl::Nothing, ServerStatusResult>;
using ServerDeleteClientProc = rfl::rpc::Procedure<"Server.DeleteClient", IdParams, ServerStatusResult>;
using ServerAuthenticateProc = rfl::rpc::Procedure<"Server.Authenticate", ServerAuthenticateParams, std::string>;

using GeneralGetRpcCommandsProc = rfl::rpc::Procedure<"General.GetRPCCommands", rfl::Nothing, GetRpcCommandsResult>;

using ControlApi =
    rfl::rpc::Group<ClientGetStatusProc, ClientSetVolumeProc, ClientSetLatencyProc, ClientSetNameProc, GroupGetStatusProc, GroupSetNameProc, GroupSetMuteProc,
                    GroupSetStreamProc, GroupSetClientsProc, StreamControlProc, StreamSetPropertyProc, StreamAddStreamProc, StreamRemoveStreamProc,
                    ServerGetRpcVersionProc, ServerGetStatusProc, ServerDeleteClientProc, ServerAuthenticateProc, GeneralGetRpcCommandsProc>;

/// Encodes an outgoing JSON-RPC 2.0 notification via rfl::rpc::jsonrpc.
template <class Payload>
std::string encodeNotification(std::string method, const Payload& payload)
{
    return rfl::rpc::jsonrpc::encode_notification(std::move(method), payload);
}

/// Property value variant for Stream.SetProperty.
using StreamPropertyValue = std::variant<LoopStatus, bool, int16_t, float>;

/// Backend abstraction decoupling RPC routing/validation from Server internals for testability.
class ControlBackend
{
public:
    using StreamResultHandler = std::function<void(const snapcast::ErrorCode& ec)>;

    virtual ~ControlBackend() = default;

    virtual const ServerSettings& getSettings() const = 0;
    virtual void updateClientSettings(const ClientInfoPtr& client) = 0;
    virtual void assignClientStream(const std::string& client_id, const std::string& stream_id) = 0;
    virtual void clearClientStream(const std::string& client_id) = 0;
    virtual bool hasStream(const std::string& id) const = 0;
    virtual std::string addStream(const std::string& uri) = 0;
    virtual bool removeStream(const std::string& id) = 0;
    virtual rfl::json::Raw getStreamsRaw() const = 0;
    virtual void streamControl(const std::string& stream_id, const std::string& command, const std::optional<float>& value, StreamResultHandler&& handler) = 0;
    virtual void streamSetProperty(const std::string& stream_id, const std::string& property, const StreamPropertyValue& value,
                                   StreamResultHandler&& handler) = 0;
};

/// JSON-RPC 2.0 control plane router powered by rfl::rpc::Router and rfl::rpc::jsonrpc.
class ControlRpc
{
public:
    /// Callback invoked with the outgoing JSON-RPC response frame (empty for notifications)
    /// and any outgoing notification frame to broadcast to other control sessions (empty if none).
    using OnComplete = std::function<void(const std::string& response, const std::string& notification)>;

    explicit ControlRpc(ControlBackend& backend);

    /// Dispatch a raw JSON-RPC 2.0 frame (single request, notification, or batch array).
    void handleMessage(const std::string& message, AuthInfo& authinfo, const OnComplete& on_complete) const;

    /// Access underlying rfl::rpc::Router (e.g. for inspection/testing).
    const rfl::rpc::Router<>& router() const noexcept
    {
        return router_;
    }

    /// Generate the structured rfl::rpc manifest JSON for Snapcast's ControlApi.
    static std::string manifestJson(yyjson_write_flag flag = 0);

private:
    struct MethodMetadata
    {
        std::string method;
        bool requires_authentication = true;
        bool requires_authorization = true;
        RpcCommandDesc description;

        bool hasPermission(const AuthInfo& authinfo) const;
    };

    template <class Proc, class Fn>
    void registerRpc(RpcCommandDesc desc, Fn&& handler, bool req_auth = true, bool req_authz = true);

    void registerMethods();
    static rfl::rpc::Response makeInvalidParams(const std::string& detail);
    static rfl::rpc::Response makeInternalError(const std::string& detail);
    static std::optional<rfl::rpc::Response> checkAuth(const MethodMetadata& meta, const AuthInfo& authinfo);
    static rfl::rpc::Response errorCodeToResponse(const snapcast::ErrorCode& ec);
    static ClientInfoPtr findClient(const std::string& id);
    static GroupPtr findGroup(const std::string& id);
    ServerStatusDto getServerStatusDto() const;

    ControlBackend& backend_;
    rfl::rpc::Router<> router_;
    std::vector<MethodMetadata> metadata_;
};

} // namespace snapcast::rpc
