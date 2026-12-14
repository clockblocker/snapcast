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

// prototype/interface header file
#include "control_requests.hpp"

// local headers
#include "common/aixlog.hpp"
#include "common/stream_uri.hpp"
#include "common/utils/file_utils.hpp"

// standard headers
#include <algorithm>
#include <cctype>
#include <filesystem>
#include <memory>
#include <mutex>
#include <type_traits>
#include <utility>

static constexpr auto LOG_TAG = "ControlRequest";

namespace snapcast::rpc
{

namespace detail
{

// Wire envelopes duplicated from rfl::rpc::jsonrpc::internal because
// rfl::rpc::jsonrpc does not expose a public encode_response() helper for
// asynchronous / deferred completions.
struct WireResultEnvelope { rfl::Literal<"2.0"> jsonrpc{}; rfl::json::Raw id{}; rfl::json::Raw result{}; };
struct WireErrorObject { int code = rfl::rpc::jsonrpc::kInternalError; std::string message{}; std::optional<rfl::json::Raw> data = std::nullopt; };
struct WireErrorEnvelope { rfl::Literal<"2.0"> jsonrpc{}; rfl::json::Raw id{}; WireErrorObject error{}; };
struct DeferredSentinel { size_t __snapcast_deferred_idx__ = 0; };
struct DeferredSentinelEnvelope { std::optional<DeferredSentinel> result; };

} // namespace detail

namespace
{

using detail::DeferredSentinel;
using detail::DeferredSentinelEnvelope;
using detail::WireErrorEnvelope;
using detail::WireErrorObject;
using detail::WireResultEnvelope;

std::string encodeJsonRpcResponse(const rfl::rpc::RequestId& id, const rfl::rpc::Response& resp)
{
    return std::visit(
        [&]<class T>(const T& body) -> std::string
        {
            if constexpr (std::same_as<T, rfl::rpc::Response::Success>)
                return rfl::json::write(WireResultEnvelope{.jsonrpc = {}, .id = id.raw(), .result = body.value});
            else if constexpr (std::same_as<T, rfl::rpc::Response::Failure>)
            {
                const int code = body.failure.code != 0 ? body.failure.code : rfl::rpc::jsonrpc::kDefaultAppError;
                return rfl::json::write(WireErrorEnvelope{
                    .jsonrpc = {}, .id = id.raw(), .error = WireErrorObject{.code = code, .message = body.failure.message, .data = body.failure.error}});
            }
            else if constexpr (std::same_as<T, rfl::rpc::Response::Die>)
                return rfl::json::write(WireErrorEnvelope{
                    .jsonrpc = {}, .id = id.raw(), .error = WireErrorObject{.code = body.defect.code, .message = body.defect.message, .data = std::nullopt}});
            else
                return rfl::json::write(WireErrorEnvelope{
                    .jsonrpc = {},
                    .id = id.raw(),
                    .error = WireErrorObject{.code = rfl::rpc::jsonrpc::kInternalError, .message = "Request interrupted", .data = std::nullopt}});
        },
        resp.body);
}

/// Tracks an async Stream.Control / Stream.SetProperty call across the sync
/// Router::dispatch boundary. Thread-safe in case the backend callback fires
/// on another Boost.Asio thread before attach() runs.
struct AsyncDispatchState
{
    using DoneFn = std::function<void(rfl::rpc::Response)>;

    std::mutex mutex;
    bool sync_phase = true;
    std::optional<rfl::rpc::Response> completed_resp;
    bool is_notification = false;
    rfl::rpc::RequestId id;
    size_t deferred_index = 0;
    DoneFn on_done;

    void complete(rfl::rpc::Response resp)
    {
        DoneFn cb;
        {
            std::lock_guard<std::mutex> lock(mutex);
            if (sync_phase || !on_done)
            {
                completed_resp = std::move(resp);
                return;
            }
            cb = std::move(on_done);
        }
        cb(std::move(resp));
    }

    void attach(DoneFn cb)
    {
        std::optional<rfl::rpc::Response> immediate;
        {
            std::lock_guard<std::mutex> lock(mutex);
            if (completed_resp.has_value())
                immediate = std::move(completed_resp);
            else
            {
                on_done = std::move(cb);
                return;
            }
        }
        cb(std::move(*immediate));
    }
};

struct BatchAsyncCoordinator
{
    std::mutex mutex;
    std::vector<rfl::json::Raw> slots;
    size_t remaining = 0;
    std::string notification_wire;
    ControlRpc::OnComplete on_complete;
};

/// Per-dispatch call scope smuggled via thread_local because rfl::rpc::Context
/// and rfl::rpc::jsonrpc::handle_frame provide no user-state / session pointer.
struct CallScope
{
    AuthInfo* authinfo = nullptr;
    std::vector<rfl::json::Raw> notifications;
    std::vector<std::shared_ptr<AsyncDispatchState>> deferred;
};

thread_local CallScope* g_current_call_scope = nullptr;

struct ScopedCallGuard
{
    CallScope* prev = nullptr;
    explicit ScopedCallGuard(CallScope* scope) : prev(g_current_call_scope) { g_current_call_scope = scope; }
    ~ScopedCallGuard() { g_current_call_scope = prev; }
    ScopedCallGuard(const ScopedCallGuard&) = delete;
    ScopedCallGuard& operator=(const ScopedCallGuard&) = delete;
};

template <class Payload>
void pushNotification(std::string method, const Payload& payload)
{
    if (g_current_call_scope != nullptr)
        g_current_call_scope->notifications.push_back(
            rfl::json::Raw::from_trusted_string(rfl::rpc::jsonrpc::encode_notification(std::move(method), payload)));
}

bool startsWithArray(std::string_view sv)
{
    for (unsigned char ch : sv)
        if (!std::isspace(ch))
            return ch == '[';
    return false;
}

HostDto toHostDto(const Host& h)
{
    return HostDto{.arch = h.arch, .ip = h.ip, .mac = h.mac, .name = h.name, .os = h.os};
}

SnapclientDto toSnapclientDto(const Snapclient& s)
{
    return SnapclientDto{.name = utils::string::trim_copy(s.name), .protocolVersion = s.protocolVersion, .version = utils::string::trim_copy(s.version)};
}

SnapserverDto toSnapserverDto(const Snapserver& s)
{
    return SnapserverDto{
        .controlProtocolVersion = s.controlProtocolVersion,
        .name = utils::string::trim_copy(s.name),
        .protocolVersion = s.protocolVersion,
        .version = utils::string::trim_copy(s.version),
    };
}

rfl::rpc::Response toOkOrError(const snapcast::ErrorCode& ec)
{
    if (ec)
        return rfl::rpc::Response::die(ec.detailed_message(), ec.value());
    return rfl::rpc::Router<>::succeed(std::string("ok"));
}

template <class StartFn>
rfl::rpc::Response dispatchAsync(const rfl::rpc::Context& ctx, const std::string& label, StartFn&& start_fn)
{
    auto state = std::make_shared<AsyncDispatchState>();
    state->is_notification = ctx.is_notification;
    state->id = ctx.id.value_or(rfl::rpc::RequestId{});

    start_fn([state, label](const snapcast::ErrorCode& ec)
    {
        auto log_level = ec ? AixLog::Severity::error : AixLog::Severity::debug;
        LOG(log_level, LOG_TAG) << "Response to '" << label << "': " << ec << ", message: " << ec.detailed_message() << ", msg: " << ec.message()
                                << ", category: " << ec.category().name() << "\n";
        state->complete(toOkOrError(ec));
    });

    std::optional<rfl::rpc::Response> sync_resp;
    {
        std::lock_guard<std::mutex> lock(state->mutex);
        state->sync_phase = false;
        if (state->completed_resp.has_value())
            sync_resp = std::move(state->completed_resp);
    }
    if (sync_resp.has_value())
        return std::move(*sync_resp);

    if (g_current_call_scope != nullptr)
    {
        state->deferred_index = g_current_call_scope->deferred.size();
        g_current_call_scope->deferred.push_back(state);
        return rfl::rpc::Router<>::succeed(DeferredSentinel{.__snapcast_deferred_idx__ = state->deferred_index});
    }
    return rfl::rpc::Response::fail(rfl::json::Raw::from_trusted_string(rfl::json::write(std::string("Async call outside dispatch scope"))), "Internal error",
                                    rfl::rpc::jsonrpc::kInternalError);
}

} // namespace

// ============================================================================
// Model -> Reflected DTO Converters
// ============================================================================

VolumeDto toVolumeDto(const Volume& vol)
{
    return VolumeDto{.muted = vol.muted, .percent = vol.percent};
}

ClientDto toClientDto(const ClientInfo& c)
{
    return ClientDto{
        .config = ClientConfigDto{.instance = c.config.instance, .latency = c.config.latency, .name = utils::string::trim_copy(c.config.name),
                                  .volume = toVolumeDto(c.config.volume)},
        .connected = c.connected,
        .host = toHostDto(c.host),
        .id = c.id,
        .lastSeen = LastSeenDto{.sec = static_cast<int64_t>(c.lastSeen.tv_sec), .usec = static_cast<int64_t>(c.lastSeen.tv_usec)},
        .snapclient = toSnapclientDto(c.snapclient),
    };
}

GroupDto toGroupDto(const Group& g)
{
    GroupDto out;
    out.clients.reserve(g.clients.size());
    for (const auto& client : g.clients)
        out.clients.push_back(toClientDto(*client));
    out.id = utils::string::trim_copy(g.id);
    out.muted = g.muted;
    out.name = utils::string::trim_copy(g.name);
    out.stream_id = utils::string::trim_copy(g.streamId);
    return out;
}

ServerStatusDto buildServerStatusDto(rfl::json::Raw streams)
{
    Host host;
    host.update();
    Snapserver snapserver("Snapserver", VERSION);

    auto groups = Config::instance().getGroups();
    std::vector<GroupDto> group_dtos;
    group_dtos.reserve(groups.size());
    for (const auto& group : groups)
        group_dtos.push_back(toGroupDto(*group));

    return ServerStatusDto{
        .groups = std::move(group_dtos),
        .server = ServerHostDto{.host = toHostDto(host), .snapserver = toSnapserverDto(snapserver)},
        .streams = std::move(streams),
    };
}

// ============================================================================
// ControlRpc Helpers
// ============================================================================

bool ControlRpc::MethodMetadata::hasPermission(const AuthInfo& authinfo) const
{
    if (!requires_authentication && !requires_authorization)
        return true;
    if (requires_authentication && !authinfo.isAuthenticated())
        return false;
    if (!requires_authorization)
        return true;
    return authinfo.hasPermission(method);
}

rfl::rpc::Response ControlRpc::makeInvalidParams(const std::string& detail)
{
    return rfl::rpc::Response::fail(rfl::json::Raw::from_trusted_string(rfl::json::write(detail)), "Invalid params", rfl::rpc::jsonrpc::kInvalidParams);
}

rfl::rpc::Response ControlRpc::makeInternalError(const std::string& detail)
{
    return rfl::rpc::Response::fail(rfl::json::Raw::from_trusted_string(rfl::json::write(detail)), "Internal error", rfl::rpc::jsonrpc::kInternalError);
}

std::optional<rfl::rpc::Response> ControlRpc::checkAuth(const MethodMetadata& meta, const AuthInfo& authinfo)
{
    if (meta.hasPermission(authinfo))
        return std::nullopt;
    if (!authinfo.isAuthenticated())
        return rfl::rpc::Response::die("Unauthorized", 401);
    return rfl::rpc::Response::die("Forbidden", 403);
}

rfl::rpc::Response ControlRpc::errorCodeToResponse(const snapcast::ErrorCode& ec)
{
    return toOkOrError(ec);
}

ClientInfoPtr ControlRpc::findClient(const std::string& id)
{
    return Config::instance().getClientInfo(id);
}

GroupPtr ControlRpc::findGroup(const std::string& id)
{
    return Config::instance().getGroup(id);
}

ServerStatusDto ControlRpc::getServerStatusDto() const
{
    return buildServerStatusDto(backend_.getStreamsRaw());
}

template <class Proc, class Fn>
void ControlRpc::registerRpc(RpcCommandDesc desc, Fn&& handler, bool req_auth, bool req_authz)
{
    const size_t idx = metadata_.size();
    metadata_.push_back(MethodMetadata{
        .method = Proc::name.str(),
        .requires_authentication = req_auth,
        .requires_authorization = req_authz,
        .description = std::move(desc),
    });

    using Payload = typename Proc::Payload;
    auto fn = std::forward<Fn>(handler);

    if constexpr (std::same_as<Payload, rfl::Nothing>)
    {
        router_.add<Proc>([this, idx, fn = std::move(fn)](const rfl::rpc::Context& ctx) -> rfl::rpc::Response
        {
            if (g_current_call_scope != nullptr && g_current_call_scope->authinfo != nullptr)
                if (auto denied = checkAuth(metadata_[idx], *g_current_call_scope->authinfo))
                    return *denied;

            if constexpr (std::invocable<const Fn&, const rfl::rpc::Context&>)
            {
                using Ret = std::remove_cvref_t<std::invoke_result_t<const Fn&, const rfl::rpc::Context&>>;
                if constexpr (std::same_as<Ret, rfl::rpc::Response>)
                    return fn(ctx);
                else
                    return rfl::rpc::Router<>::succeed(fn(ctx));
            }
            else
            {
                using Ret = std::remove_cvref_t<std::invoke_result_t<const Fn&>>;
                if constexpr (std::same_as<Ret, rfl::rpc::Response>)
                    return fn();
                else
                    return rfl::rpc::Router<>::succeed(fn());
            }
        });
    }
    else
    {
        router_.add<Proc>([this, idx, fn = std::move(fn)](const rfl::rpc::Context& ctx, const Payload& req) -> rfl::rpc::Response
        {
            if (g_current_call_scope != nullptr && g_current_call_scope->authinfo != nullptr)
                if (auto denied = checkAuth(metadata_[idx], *g_current_call_scope->authinfo))
                    return *denied;

            if constexpr (std::invocable<const Fn&, const rfl::rpc::Context&, const Payload&>)
            {
                using Ret = std::remove_cvref_t<std::invoke_result_t<const Fn&, const rfl::rpc::Context&, const Payload&>>;
                if constexpr (std::same_as<Ret, rfl::rpc::Response>)
                    return fn(ctx, req);
                else
                    return rfl::rpc::Router<>::succeed(fn(ctx, req));
            }
            else
            {
                using Ret = std::remove_cvref_t<std::invoke_result_t<const Fn&, const Payload&>>;
                if constexpr (std::same_as<Ret, rfl::rpc::Response>)
                    return fn(req);
                else
                    return rfl::rpc::Router<>::succeed(fn(req));
            }
        });
    }
}

// ============================================================================
// ControlRpc Construction & Method Registration
// ============================================================================

ControlRpc::ControlRpc(ControlBackend& backend) : backend_(backend)
{
    registerMethods();
}

void ControlRpc::registerMethods()
{
    router_
        .on_decode_error([](rfl::Error&& err) -> rfl::rpc::Response { return makeInvalidParams(err.what()); })
        .on_exception<std::exception>([](const std::exception& e) -> rfl::rpc::Response
        {
            LOG(ERROR, LOG_TAG) << "ControlRpc exception: " << e.what() << "\n";
            return makeInternalError(e.what());
        });

    // ---- Client.* ----
    registerRpc<ClientGetStatusProc>(
        {"Get client status", std::array<std::string, 2>{"object", "Client status, information and settings"},
         std::vector<RpcCommandParamDesc>{{"id", "client id", "string"}}},
        [](const IdParams& req) -> rfl::rpc::Response
        {
            auto client = findClient(req.id);
            if (!client)
                return makeInternalError("Client not found");
            return rfl::rpc::Router<>::succeed(ClientStatusResult{.client = toClientDto(*client)});
        });

    registerRpc<ClientSetVolumeProc>(
        {"Set client volume", std::nullopt, std::vector<RpcCommandParamDesc>{{"volume", "muted [bool] and volume [percent]", "object"}}},
        [this](const ClientSetVolumeParams& req) -> rfl::rpc::Response
        {
            auto client = findClient(req.id);
            if (!client)
                return makeInternalError("Client not found");
            if (req.volume.percent.has_value())
                client->config.volume.percent = *req.volume.percent;
            if (req.volume.muted.has_value())
                client->config.volume.muted = *req.volume.muted;

            VolumeDto vol = toVolumeDto(client->config.volume);
            pushNotification("Client.OnVolumeChanged", ClientVolumeChangedNotification{.id = client->id, .volume = vol});
            backend_.updateClientSettings(client);
            return rfl::rpc::Router<>::succeed(VolumeResult{.volume = vol});
        });

    registerRpc<ClientSetLatencyProc>(
        {"Set additional client audio latency", std::nullopt,
         std::vector<RpcCommandParamDesc>{{"id", "client id", "string"}, {"latency", "value [ms]", "number"}}},
        [this](const ClientSetLatencyParams& req) -> rfl::rpc::Response
        {
            int latency = std::clamp(req.latency, -10000, backend_.getSettings().stream.bufferMs);
            auto client = findClient(req.id);
            if (!client)
                return makeInternalError("Client not found");
            client->config.latency = latency;

            pushNotification("Client.OnLatencyChanged", ClientLatencyChangedNotification{.id = client->id, .latency = client->config.latency});
            backend_.updateClientSettings(client);
            return rfl::rpc::Router<>::succeed(LatencyResult{.latency = client->config.latency});
        });

    registerRpc<ClientSetNameProc>(
        {"Set name of a client", std::nullopt, std::vector<RpcCommandParamDesc>{{"name", "new client name", "string"}}},
        [this](const ClientSetNameParams& req) -> rfl::rpc::Response
        {
            auto client = findClient(req.id);
            if (!client)
                return makeInternalError("Client not found");
            client->config.name = req.name;

            pushNotification("Client.OnNameChanged", ClientNameChangedNotification{.id = client->id, .name = client->config.name});
            backend_.updateClientSettings(client);
            return rfl::rpc::Router<>::succeed(NameResult{.name = client->config.name});
        });

    // ---- Group.* ----
    registerRpc<GroupGetStatusProc>(
        {"Get status of a group", std::array<std::string, 2>{"object", "Group status, information and settings"},
         std::vector<RpcCommandParamDesc>{{"id", "group id", "string"}}},
        [](const IdParams& req) -> rfl::rpc::Response
        {
            auto group = findGroup(req.id);
            if (!group)
                return makeInternalError("Group not found");
            return rfl::rpc::Router<>::succeed(GroupStatusResult{.group = toGroupDto(*group)});
        });

    registerRpc<GroupSetNameProc>(
        {"Set name of a group", std::nullopt,
         std::vector<RpcCommandParamDesc>{{"id", "group id", "string"}, {"name", "new name of the group", "string"}}},
        [](const GroupSetNameParams& req) -> rfl::rpc::Response
        {
            auto group = findGroup(req.id);
            if (!group)
                return makeInternalError("Group not found");
            group->name = req.name;

            pushNotification("Group.OnNameChanged", GroupNameChangedNotification{.id = group->id, .name = group->name});
            return rfl::rpc::Router<>::succeed(NameResult{.name = group->name});
        });

    registerRpc<GroupSetMuteProc>(
        {"Mute a grouo", std::nullopt, std::vector<RpcCommandParamDesc>{{"id", "id of the group", "string"}, {"mute", "true or false", "boolean"}}},
        [this](const GroupSetMuteParams& req) -> rfl::rpc::Response
        {
            auto group = findGroup(req.id);
            if (!group)
                return makeInternalError("Group not found");
            group->muted = req.mute;
            for (const auto& client : group->clients)
                backend_.updateClientSettings(client);

            pushNotification("Group.OnMute", GroupMuteNotification{.id = group->id, .mute = group->muted});
            return rfl::rpc::Router<>::succeed(MuteResult{.mute = group->muted});
        });

    registerRpc<GroupSetStreamProc>(
        {"Assign a stream to a group", std::nullopt,
         std::vector<RpcCommandParamDesc>{{"id", "id of the group", "string"}, {"stream_id", "id of the stream", "string"}}},
        [this](const GroupSetStreamParams& req) -> rfl::rpc::Response
        {
            if (!backend_.hasStream(req.stream_id))
                return makeInternalError("Stream not found");
            auto group = findGroup(req.id);
            if (!group)
                return makeInternalError("Group not found");
            group->streamId = req.stream_id;
            for (const auto& client : group->clients)
                backend_.assignClientStream(client->id, req.stream_id);

            pushNotification("Group.OnStreamChanged", GroupStreamChangedNotification{.id = group->id, .stream_id = group->streamId});
            return rfl::rpc::Router<>::succeed(StreamIdResult{.stream_id = group->streamId});
        });

    registerRpc<GroupSetClientsProc>(
        {"Assign clients to a group", std::nullopt,
         std::vector<RpcCommandParamDesc>{{"id", "id of the group", "string"}, {"clients", "list of client ids", "array"}}},
        [this](const GroupSetClientsParams& req) -> rfl::rpc::Response
        {
            auto group = findGroup(req.id);
            if (!group)
                return makeInternalError("Group not found");

            for (auto iter = group->clients.begin(); iter != group->clients.end();)
            {
                auto client = *iter;
                if (std::find(req.clients.begin(), req.clients.end(), client->id) != req.clients.end())
                {
                    ++iter;
                    continue;
                }
                iter = group->clients.erase(iter);
                GroupPtr newGroup = Config::instance().addClientInfo(client);
                newGroup->streamId = group->streamId;
            }

            for (const auto& clientId : req.clients)
            {
                ClientInfoPtr client = Config::instance().getClientInfo(clientId);
                if (!client)
                    continue;
                GroupPtr oldGroup = Config::instance().getGroupFromClient(client);
                if (oldGroup && (oldGroup->id == group->id))
                    continue;
                if (oldGroup)
                {
                    oldGroup->removeClient(client);
                    Config::instance().remove(oldGroup);
                }
                group->addClient(client);
                backend_.assignClientStream(client->id, group->streamId);
            }

            if (group->empty())
                Config::instance().remove(group);

            auto server_status = getServerStatusDto();
            pushNotification("Server.OnUpdate", ServerUpdateNotification{.server = server_status});
            return rfl::rpc::Router<>::succeed(ServerStatusResult{.server = std::move(server_status)});
        });

    // ---- Stream.* ----
    registerRpc<StreamControlProc>(
        {"Control a stream (setPositiom, seek, next, previous, pause, playPause, stop, play)"},
        [this](const rfl::rpc::Context& ctx, const StreamControlParams& req) -> rfl::rpc::Response
        {
            LOG(INFO, LOG_TAG) << "Stream.Control id: " << req.id << ", command: " << req.command
                               << ", params: " << (req.params ? req.params->str() : "") << "\n";
            if (!backend_.hasStream(req.id))
                return makeInternalError("Stream not found");

            std::optional<float> value;
            if (req.command == "setPosition")
            {
                auto parsed = req.params ? rfl::json::read<StreamSetPositionParams>(req.params->str()) : rfl::Result<StreamSetPositionParams>(rfl::error(""));
                if (!parsed)
                    return makeInvalidParams("setPosition requires parameter 'position'");
                value = parsed->position;
            }
            else if (req.command == "seek")
            {
                auto parsed = req.params ? rfl::json::read<StreamSeekParams>(req.params->str()) : rfl::Result<StreamSeekParams>(rfl::error(""));
                if (!parsed)
                    return makeInvalidParams("Seek requires parameter 'offset'");
                value = parsed->offset;
            }
            else if (req.command != "next" && req.command != "previous" && req.command != "pause" && req.command != "playPause" && req.command != "stop" &&
                     req.command != "play")
            {
                return makeInvalidParams("Command '" + req.command + "' not supported");
            }

            return dispatchAsync(ctx, req.command, [&](ControlBackend::StreamResultHandler&& cb)
            {
                backend_.streamControl(req.id, req.command, value, std::move(cb));
            });
        });

    registerRpc<StreamSetPropertyProc>(
        {"Set stream property (loopStatus, shuffle, volume, mute, rate)"},
        [this](const rfl::rpc::Context& ctx, const StreamSetPropertyParams& req) -> rfl::rpc::Response
        {
            LOG(INFO, LOG_TAG) << "Stream.SetProperty id: " << req.id << ", property: " << req.property << ", value: " << req.value.str() << "\n";
            if (!backend_.hasStream(req.id))
                return makeInternalError("Stream not found");

            StreamPropertyValue prop_val;
            if (req.property == "loopStatus")
            {
                auto s = rfl::json::read<std::string>(req.value.str());
                std::string val = s ? *s : std::string{};
                LoopStatus ls = s ? loop_status_from_string(val) : LoopStatus::kUnknown;
                if (ls == LoopStatus::kUnknown)
                    return makeInvalidParams("Value for loopStatus must be one of 'none', 'track', 'playlist'");
                prop_val = ls;
            }
            else if (req.property == "shuffle" || req.property == "mute")
            {
                auto b = rfl::json::read<bool>(req.value.str());
                if (!b)
                    return makeInvalidParams("Value for " + req.property + " must be bool");
                prop_val = *b;
            }
            else if (req.property == "volume")
            {
                auto v = rfl::json::read<int16_t>(req.value.str());
                if (!v)
                    return makeInvalidParams("Value for volume must be an int");
                prop_val = *v;
            }
            else if (req.property == "rate")
            {
                auto f = rfl::json::read<float>(req.value.str());
                if (!f)
                    return makeInvalidParams("Value for rate must be float");
                prop_val = *f;
            }
            else
            {
                return makeInvalidParams("Property '" + req.property + "' not supported");
            }

            return dispatchAsync(ctx, req.property, [&](ControlBackend::StreamResultHandler&& cb)
            {
                backend_.streamSetProperty(req.id, req.property, prop_val, std::move(cb));
            });
        });

    registerRpc<StreamAddStreamProc>(
        {"Add a stream"},
        [this](const StreamAddParams& req) -> rfl::rpc::Response
        {
            std::string stream_uri = req.streamUri;
            StreamUri parsed_uri(stream_uri);
            std::filesystem::path script = parsed_uri.getQuery("controlscript");
            if (!script.empty())
            {
                auto abs_script = utils::file::isInDirectory(script, backend_.getSettings().stream.plugin_dir);
                if (!abs_script)
                    return makeInvalidParams("controlscript must be located in '" + backend_.getSettings().stream.plugin_dir.native() + "'");
                if (!std::filesystem::exists(abs_script.value()))
                    return makeInvalidParams("controlscript '" + abs_script->native() + "' does not exist");
                parsed_uri.query["controlscript"] = abs_script.value();
                stream_uri = parsed_uri.toString();
            }

            LOG(INFO, LOG_TAG) << "Stream.AddStream(" << stream_uri << ")\n";
            std::string stream_id = backend_.addStream(stream_uri);
            if (stream_id.empty())
                return makeInternalError("Stream not created");

            pushNotification("Server.OnUpdate", ServerUpdateNotification{.server = getServerStatusDto()});
            return rfl::rpc::Router<>::succeed(IdResult{.id = std::move(stream_id)});
        });

    registerRpc<StreamRemoveStreamProc>(
        {"Remove a stream"},
        [this](const IdParams& req) -> rfl::rpc::Response
        {
            LOG(INFO, LOG_TAG) << "Stream.RemoveStream(" << req.id << ")\n";
            if (!backend_.removeStream(req.id))
                return makeInvalidParams("Stream with id '" + req.id + "' not found");

            for (const auto& group : Config::instance().getGroups())
            {
                if (group->streamId == req.id)
                {
                    group->streamId = "";
                    for (const auto& client : group->clients)
                        backend_.clearClientStream(client->id);
                }
            }

            pushNotification("Server.OnUpdate", ServerUpdateNotification{.server = getServerStatusDto()});
            return rfl::rpc::Router<>::succeed(IdResult{.id = req.id});
        });

    // ---- Server.* ----
    registerRpc<ServerGetRpcVersionProc>({"Get the RPC version"}, []() { return RpcVersionResult{.major = 23, .minor = 0, .patch = 0}; });

    registerRpc<ServerGetStatusProc>({"Get server status"}, [this]() { return ServerStatusResult{.server = getServerStatusDto()}; });

    registerRpc<ServerDeleteClientProc>(
        {"Delete client"},
        [this](const IdParams& req) -> rfl::rpc::Response
        {
            auto client = findClient(req.id);
            if (!client)
                return makeInternalError("Client not found");

            Config::instance().remove(client);
            auto server_status = getServerStatusDto();
            pushNotification("Server.OnUpdate", ServerUpdateNotification{.server = server_status});
            return rfl::rpc::Router<>::succeed(ServerStatusResult{.server = std::move(server_status)});
        });

    registerRpc<ServerAuthenticateProc>(
        {"Authenticate"},
        [](const ServerAuthenticateParams& req) -> rfl::rpc::Response
        {
            if (g_current_call_scope == nullptr || g_current_call_scope->authinfo == nullptr)
                return makeInternalError("Missing session auth context");
            LOG(INFO, LOG_TAG) << "Authorization scheme: " << req.scheme << "\n";
            auto ec = g_current_call_scope->authinfo->authenticate(req.scheme, req.param);
            if (ec)
            {
                LOG(ERROR, LOG_TAG) << "Auth error: " << ec.detailed_message() << "\n";
                return rfl::rpc::Response::die(ec.detailed_message(), ec.value());
            }
            return rfl::rpc::Router<>::succeed(std::string("ok"));
        },
        false, false);

    // ---- General.* ----
    registerRpc<GeneralGetRpcCommandsProc>(
        {"Get available RPC commands", std::array<std::string, 2>{"array", "List of RPC commands"}},
        [this]() -> GetRpcCommandsResult
        {
            GetRpcCommandsResult result;
            result.commands.reserve(metadata_.size());
            const AuthInfo* auth = g_current_call_scope ? g_current_call_scope->authinfo : nullptr;
            for (const auto& meta : metadata_)
            {
                result.commands.push_back(RpcCommandInfo{
                    .method = meta.method,
                    .hasPermission = auth ? meta.hasPermission(*auth) : true,
                    .req = RpcCommandRequires{.authentication = meta.requires_authentication, .authorization = meta.requires_authorization},
                    .description = meta.description,
                });
            }
            std::sort(result.commands.begin(), result.commands.end(),
                      [](const RpcCommandInfo& lhs, const RpcCommandInfo& rhs) { return lhs.method < rhs.method; });
            return result;
        },
        true, false);
}

// ============================================================================
// ControlRpc Dispatch
// ============================================================================

void ControlRpc::handleMessage(const std::string& message, AuthInfo& authinfo, const OnComplete& on_complete) const
{
    const bool was_batch = startsWithArray(message);
    CallScope scope;
    scope.authinfo = &authinfo;

    std::string emitted_response;
    {
        ScopedCallGuard guard(&scope);
        rfl::rpc::jsonrpc::handle_frame(message, router_, [&](const std::string& frame) { emitted_response = frame; });
    }

    std::string notification_wire;
    if (!scope.notifications.empty())
    {
        if (was_batch || scope.notifications.size() > 1)
            notification_wire = rfl::json::write(scope.notifications);
        else
            notification_wire = scope.notifications.front().str();
    }

    // Fast path: all requests completed synchronously
    if (scope.deferred.empty())
    {
        on_complete(emitted_response, notification_wire);
        return;
    }

    // Single async request (Stream.Control / Stream.SetProperty)
    if (!was_batch && scope.deferred.size() == 1)
    {
        auto state = scope.deferred.front();
        state->attach([state, on_complete, notif = std::move(notification_wire)](rfl::rpc::Response resp)
        {
            if (state->is_notification)
            {
                on_complete("", notif);
                return;
            }
            on_complete(encodeJsonRpcResponse(state->id, resp), notif);
        });
        return;
    }

    // Mixed sync/async JSON-RPC batch: replace deferred sentinel slots as async calls complete
    auto coord = std::make_shared<BatchAsyncCoordinator>();
    coord->remaining = scope.deferred.size();
    coord->notification_wire = std::move(notification_wire);
    coord->on_complete = on_complete;

    if (!emitted_response.empty())
    {
        if (auto parsed_slots = rfl::json::read<std::vector<rfl::json::Raw>>(emitted_response); parsed_slots)
            coord->slots = std::move(*parsed_slots);
    }

    std::vector<std::optional<size_t>> deferred_to_slot(scope.deferred.size(), std::nullopt);
    for (size_t i = 0; i < coord->slots.size(); ++i)
    {
        if (auto env = rfl::json::read<DeferredSentinelEnvelope>(coord->slots[i].str()); env && env->result.has_value())
        {
            const size_t def_idx = env->result->__snapcast_deferred_idx__;
            if (def_idx < deferred_to_slot.size())
                deferred_to_slot[def_idx] = i;
        }
    }

    for (size_t def_idx = 0; def_idx < scope.deferred.size(); ++def_idx)
    {
        auto state = scope.deferred[def_idx];
        const auto slot_opt = deferred_to_slot[def_idx];
        state->attach([coord, state, slot_opt](rfl::rpc::Response resp)
        {
            bool finished = false;
            std::string final_response;
            std::string final_notif;
            ControlRpc::OnComplete cb;
            {
                std::lock_guard<std::mutex> lock(coord->mutex);
                if (!state->is_notification && slot_opt.has_value() && *slot_opt < coord->slots.size())
                    coord->slots[*slot_opt] = rfl::json::Raw::from_trusted_string(encodeJsonRpcResponse(state->id, resp));
                if (coord->remaining > 0)
                    --coord->remaining;
                if (coord->remaining == 0)
                {
                    finished = true;
                    if (!coord->slots.empty())
                        final_response = rfl::json::write(coord->slots);
                    final_notif = std::move(coord->notification_wire);
                    cb = std::move(coord->on_complete);
                }
            }
            if (finished && cb)
                cb(final_response, final_notif);
        });
    }
}

std::string ControlRpc::manifestJson(yyjson_write_flag flag)
{
    return rfl::rpc::to_manifest<ControlApi>(flag);
}

} // namespace snapcast::rpc
