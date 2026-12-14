/***
    This file is part of snapcast
    Copyright (C) 2014-2025  Johannes Pohl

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
#include "server.hpp"

// local headers
#include "common/aixlog.hpp"
#include "common/message/client_info.hpp"
#include "common/message/error.hpp"
#include "common/message/hello.hpp"
#include "common/message/server_settings.hpp"
#include "common/message/time.hpp"
#include "config.hpp"
#include "streamreader/control_error.hpp"

// 3rd party headers

// standard headers
#include <chrono>
#include <iostream>
#include <memory>


using namespace std;
using namespace streamreader;

using json = nlohmann::json;

static constexpr auto LOG_TAG = "Server";



Server::Server(boost::asio::io_context& io_context, ServerSettings serverSettings)
    : io_context_(io_context), config_timer_(io_context), settings_(std::move(serverSettings)), control_rpc_(*this)
{
}


void Server::onNewSession(std::shared_ptr<StreamSession> session)
{
    LOG(DEBUG, LOG_TAG) << "onNewSession\n";
    streamServer_->addSession(session);
}


void Server::onPropertiesChanged(const PcmStream* pcmStream, const Properties& properties)
{
    LOG(DEBUG, LOG_TAG) << "Properties changed, stream: " << pcmStream->getName() << ", properties: " << properties.toJson().dump(3) << "\n";

    // Send properties to all connected control clients
    auto notification = snapcast::rpc::encodeNotification(
        "Stream.OnProperties",
        snapcast::rpc::StreamPropertiesNotification{.id = pcmStream->getId(), .properties = rfl::json::Raw::from_trusted_string(properties.toJson().dump())});
    controlServer_->send(notification, nullptr);
}


void Server::onStateChanged(const PcmStream* pcmStream, ReaderState state)
{
    // clang-format off
    // Notification: {"jsonrpc":"2.0","method":"Stream.OnUpdate","params":{"id":"stream 1","stream":{"id":"stream 1","status":"idle","uri":{"fragment":"","host":"","path":"/tmp/snapfifo","query":{"chunk_ms":"20","codec":"flac","name":"stream 1","sampleformat":"48000:16:2"},"raw":"pipe:///tmp/snapfifo?name=stream 1","scheme":"pipe"}}}}
    // clang-format on
    LOG(INFO, LOG_TAG) << "onStateChanged (" << pcmStream->getName() << "): " << state << "\n";
    auto notification = snapcast::rpc::encodeNotification(
        "Stream.OnUpdate",
        snapcast::rpc::StreamUpdateNotification{.id = pcmStream->getId(), .stream = rfl::json::Raw::from_trusted_string(pcmStream->toJson().dump())});
    controlServer_->send(notification, nullptr);
}


void Server::onChunkRead(const PcmStream* pcmStream, const msg::PcmChunk& chunk)
{
    std::ignore = pcmStream;
    std::ignore = chunk;
}


void Server::onChunkEncoded(const PcmStream* pcmStream, std::shared_ptr<msg::PcmChunk> chunk, double duration)
{
    streamServer_->onChunkEncoded(pcmStream, pcmStream == streamManager_->getDefaultStream().get(), chunk, duration);
}


void Server::onResync(const PcmStream* pcmStream, double ms)
{
    LOG(INFO, LOG_TAG) << "onResync (" << pcmStream->getName() << "): " << ms << " ms\n";
}


void Server::onDisconnect(StreamSession* streamSession)
{
    // notify controllers if not yet done
    ClientInfoPtr clientInfo = Config::instance().getClientInfo(streamSession->clientId);
    if (!clientInfo || !clientInfo->connected)
        return;

    clientInfo->connected = false;
    chronos::systemtimeofday(&clientInfo->lastSeen);
    saveConfig();
    if (controlServer_ != nullptr)
    {
        // Check if there is no session of this client left
        // Can happen in case of ungraceful disconnect/reconnect or
        // in case of a duplicate client id
        if (streamServer_->getStreamSession(clientInfo->id) == nullptr)
        {
            // clang-format off
            // Notification:
            // {"jsonrpc":"2.0","method":"Client.OnDisconnect","params":{"client":{"config":{"instance":1,"latency":0,"name":"","volume":{"muted":false,"percent":81}},"connected":false,"host":{"arch":"x86_64","ip":"192.168.0.54","mac":"00:21:6a:7d:74:fc","name":"T400","os":"Linux Mint 17.3 Rosa"},"id":"00:21:6a:7d:74:fc","lastSeen":{"sec":1488025523,"usec":814067},"snapclient":{"name":"Snapclient","protocolVersion":2,"version":"0.10.0"}},"id":"00:21:6a:7d:74:fc"}}
            // clang-format on
            auto notification = snapcast::rpc::encodeNotification(
                "Client.OnDisconnect", snapcast::rpc::ClientEventNotification{.id = clientInfo->id, .client = snapcast::rpc::toClientDto(*clientInfo)});
            controlServer_->send(notification);
        }
    }
}


const ServerSettings& Server::getSettings() const
{
    return settings_;
}

void Server::updateClientSettings(const ClientInfoPtr& client)
{
    session_ptr session = streamServer_->getStreamSession(client->id);
    if (session != nullptr)
    {
        auto serverSettings = std::make_shared<msg::ServerSettings>();
        serverSettings->setBufferMs(settings_.stream.bufferMs);
        serverSettings->setVolume(client->config.volume.percent);
        GroupPtr group = Config::instance().getGroupFromClient(client);
        serverSettings->setMuted(client->config.volume.muted || (group && group->muted));
        serverSettings->setLatency(client->config.latency);
        session->send(serverSettings);
    }
}

void Server::assignClientStream(const std::string& client_id, const std::string& stream_id)
{
    PcmStreamPtr stream = streamManager_->getStream(stream_id);
    session_ptr session = streamServer_->getStreamSession(client_id);
    if (session && stream && (session->pcmStream() != stream))
    {
        session->send(stream->getHeader());
        session->setPcmStream(stream);
    }
}

void Server::clearClientStream(const std::string& client_id)
{
    session_ptr session = streamServer_->getStreamSession(client_id);
    if (session)
        session->setPcmStream(nullptr);
}

bool Server::hasStream(const std::string& id) const
{
    return streamManager_->getStream(id) != nullptr;
}

std::string Server::addStream(const std::string& uri)
{
    PcmStreamPtr stream = streamManager_->addStream(uri, PcmStream::Source::rpc);
    if (stream == nullptr)
        return {};
    stream->start(); // We start the stream, otherwise it would be silent
    return stream->getId();
}

bool Server::removeStream(const std::string& id)
{
    return streamManager_->removeStream(id);
}

rfl::json::Raw Server::getStreamsRaw() const
{
    return rfl::json::Raw::from_trusted_string(streamManager_->toJson().dump());
}

void Server::streamControl(const std::string& stream_id, const std::string& command, const std::optional<float>& value, StreamResultHandler&& handler)
{
    PcmStreamPtr stream = streamManager_->getStream(stream_id);
    if (!stream)
    {
        handler({ControlErrc::internal_error, "Stream not found"});
        return;
    }

    if (command == "setPosition")
        stream->setPosition(std::chrono::milliseconds(static_cast<int>(value.value_or(0.0f) * 1000)), std::move(handler));
    else if (command == "seek")
        stream->seek(std::chrono::milliseconds(static_cast<int>(value.value_or(0.0f) * 1000)), std::move(handler));
    else if (command == "next")
        stream->next(std::move(handler));
    else if (command == "previous")
        stream->previous(std::move(handler));
    else if (command == "pause")
        stream->pause(std::move(handler));
    else if (command == "playPause")
        stream->playPause(std::move(handler));
    else if (command == "stop")
        stream->stop(std::move(handler));
    else if (command == "play")
        stream->play(std::move(handler));
    else
        handler({ControlErrc::invalid_params, "Command '" + command + "' not supported"});
}

void Server::streamSetProperty(const std::string& stream_id, const std::string& property, const snapcast::rpc::StreamPropertyValue& value,
                               StreamResultHandler&& handler)
{
    PcmStreamPtr stream = streamManager_->getStream(stream_id);
    if (!stream)
    {
        handler({ControlErrc::internal_error, "Stream not found"});
        return;
    }

    if (property == "loopStatus")
        stream->setLoopStatus(std::get<LoopStatus>(value), std::move(handler));
    else if (property == "shuffle")
        stream->setShuffle(std::get<bool>(value), std::move(handler));
    else if (property == "volume")
        stream->setVolume(static_cast<uint16_t>(std::get<int16_t>(value)), std::move(handler));
    else if (property == "mute")
        stream->setMute(std::get<bool>(value), std::move(handler));
    else if (property == "rate")
        stream->setRate(std::get<float>(value), std::move(handler));
    else
        handler({ControlErrc::invalid_params, "Property '" + property + "' not supported"});
}


void Server::onMessageReceived(std::shared_ptr<ControlSession> controlSession, const std::string& message, const ResponseHandler& response_handler)
{
    std::lock_guard<std::mutex> lock(Config::instance().getMutex());
    control_rpc_.handleMessage(message, controlSession->authinfo,
                               [this, controlSession, response_handler](const std::string& response, const std::string& notification)
    {
        saveConfig();
        if (!notification.empty())
            controlServer_->send(notification, controlSession.get());
        response_handler(response);
    });
}



void Server::onMessageReceived(const std::shared_ptr<StreamSession>& streamSession, const msg::BaseMessage& baseMessage, char* buffer)
{
    LOG(DEBUG, LOG_TAG) << "onMessageReceived: " << baseMessage.type << ", size: " << baseMessage.size << ", id: " << baseMessage.id
                        << ", refers: " << baseMessage.refersTo << ", sent: " << baseMessage.sent.sec << "," << baseMessage.sent.usec
                        << ", recv: " << baseMessage.received.sec << "," << baseMessage.received.usec << "\n";

    std::lock_guard<std::mutex> lock(Config::instance().getMutex());
    if (baseMessage.type == message_type::kTime)
    {
        auto timeMsg = make_shared<msg::Time>();
        timeMsg->deserialize(baseMessage, buffer);
        timeMsg->refersTo = timeMsg->id;
        timeMsg->latency = timeMsg->received - timeMsg->sent;
        // LOG(INFO, LOG_TAG) << "Latency sec: " << timeMsg.latency.sec << ", usec: " << timeMsg.latency.usec << ", refers to: " << timeMsg.refersTo <<
        // "\n";
        streamSession->send(timeMsg);

        // refresh streamSession state
        ClientInfoPtr client = Config::instance().getClientInfo(streamSession->clientId);
        if (client != nullptr)
        {
            chronos::systemtimeofday(&client->lastSeen);
            client->connected = true;
        }
    }
    else if (baseMessage.type == message_type::kClientInfo)
    {
        ClientInfoPtr clientInfo = Config::instance().getClientInfo(streamSession->clientId);
        if (clientInfo == nullptr)
        {
            LOG(ERROR, LOG_TAG) << "client not found: " << streamSession->clientId << "\n";
            return;
        }
        msg::ClientInfo infoMsg;
        infoMsg.deserialize(baseMessage, buffer);

        clientInfo->config.volume.percent = infoMsg.getVolume();
        clientInfo->config.volume.muted = infoMsg.isMuted();
        auto notification = snapcast::rpc::encodeNotification(
            "Client.OnVolumeChanged",
            snapcast::rpc::ClientVolumeChangedNotification{.id = streamSession->clientId, .volume = snapcast::rpc::toVolumeDto(clientInfo->config.volume)});
        controlServer_->send(notification);
    }
    else if (baseMessage.type == message_type::kHello)
    {
        msg::Hello helloMsg;
        helloMsg.deserialize(baseMessage, buffer);
        streamSession->clientId = helloMsg.getUniqueId();
        auto auth = helloMsg.getAuth();
        // TODO: don't log passwords
        LOG(INFO, LOG_TAG) << "Hello from " << streamSession->clientId << ", host: " << helloMsg.getHostName() << ", v" << helloMsg.getVersion()
                           << ", ClientName: " << helloMsg.getClientName() << ", OS: " << helloMsg.getOS() << ", Arch: " << helloMsg.getArch()
                           << ", Protocol version: " << helloMsg.getProtocolVersion() << ", Auth: " << auth.value_or(msg::Hello::Auth{}).toJson().dump()
                           << "\n";

        if (settings_.auth.enabled)
        {
            ErrorCode ec;
            if (auth.has_value())
                ec = streamSession->authinfo.authenticate(auth->scheme, auth->param);

            std::shared_ptr<msg::Error> error_msg;
            if (!auth.has_value() || ec)
            {
                if (ec)
                    LOG(ERROR, LOG_TAG) << "Authentication failed: " << ec.detailed_message() << "\n";
                else
                    LOG(ERROR, LOG_TAG) << "Authentication required\n";
                error_msg = make_shared<msg::Error>(401, "Unauthorized", ec ? ec.detailed_message() : "Authentication required");
            }
            else if (!streamSession->authinfo.hasPermission("Streaming"))
            {
                std::string error = "Permission 'Streaming' missing";
                LOG(ERROR, LOG_TAG) << error << "\n";
                error_msg = make_shared<msg::Error>(403, "Forbidden", error);
            }

            if (error_msg)
            {
                error_msg->refersTo = helloMsg.id;
                streamSession->send(error_msg, [streamSession](boost::system::error_code ec, std::size_t length)
                {
                    LOG(DEBUG, LOG_TAG) << "Sent result: " << ec << ", len: " << length << "\n";
                    streamSession->stop();
                });
                return;
            }
        }

        bool newGroup(false);
        GroupPtr group = Config::instance().getGroupFromClient(streamSession->clientId);
        if (group == nullptr)
        {
            group = Config::instance().addClientInfo(streamSession->clientId);
            newGroup = true;
        }

        ClientInfoPtr client = group->getClient(streamSession->clientId);
        if (newGroup)
        {
            client->config.volume.percent = settings_.streamingclient.initialVolume;
        }

        LOG(DEBUG, LOG_TAG) << "Sending ServerSettings to " << streamSession->clientId << "\n";
        auto serverSettings = make_shared<msg::ServerSettings>();
        serverSettings->setVolume(client->config.volume.percent);
        serverSettings->setMuted(client->config.volume.muted || group->muted);
        serverSettings->setLatency(client->config.latency);
        serverSettings->setBufferMs(settings_.stream.bufferMs);
        serverSettings->refersTo = helloMsg.id;
        streamSession->send(serverSettings);

        client->host.mac = helloMsg.getMacAddress();
        client->host.ip = streamSession->getIP();
        client->host.name = helloMsg.getHostName();
        client->host.os = helloMsg.getOS();
        client->host.arch = helloMsg.getArch();
        client->snapclient.version = helloMsg.getVersion();
        client->snapclient.name = helloMsg.getClientName();
        client->snapclient.protocolVersion = helloMsg.getProtocolVersion();
        client->config.instance = helloMsg.getInstance();
        client->connected = true;
        chronos::systemtimeofday(&client->lastSeen);

        // Assign and update stream
        PcmStreamPtr stream = streamManager_->getStream(group->streamId);
        if (!stream)
        {
            stream = streamManager_->getDefaultStream();
            group->streamId = stream->getId();
        }
        LOG(DEBUG, LOG_TAG) << "Group: " << group->id << ", stream: " << group->streamId << "\n";

        saveConfig();

        // LOG(DEBUG, LOG_TAG) << "Sending meta data to " << streamSession->clientId << "\n";
        // streamSession->send(stream->getMeta());
        streamSession->setPcmStream(stream);
        auto headerChunk = stream->getHeader();
        LOG(DEBUG, LOG_TAG) << "Sending codec header to " << streamSession->clientId << "\n";
        streamSession->send(headerChunk);

        if (newGroup)
        {
            // clang-format off
            // Notification: {"jsonrpc":"2.0","method":"Server.OnUpdate","params":{"server":{"groups":[{"clients":[{"config":{"instance":2,"latency":6,"name":"123 456","volume":{"muted":false,"percent":48}},"connected":true,"host":{"arch":"x86_64","ip":"127.0.0.1","mac":"00:21:6a:7d:74:fc","name":"T400","os":"Linux Mint 17.3 Rosa"},"id":"00:21:6a:7d:74:fc#2","lastSeen":{"sec":1488025796,"usec":714671},"snapclient":{"name":"Snapclient","protocolVersion":2,"version":"0.10.0"}}],"id":"4dcc4e3b-c699-a04b-7f0c-8260d23c43e1","muted":false,"name":"","stream_id":"stream 2"},{"clients":[{"config":{"instance":1,"latency":0,"name":"","volume":{"muted":false,"percent":100}},"connected":true,"host":{"arch":"x86_64","ip":"127.0.0.1","mac":"00:21:6a:7d:74:fc","name":"T400","os":"Linux Mint 17.3 Rosa"},"id":"00:21:6a:7d:74:fc","lastSeen":{"sec":1488025798,"usec":728305},"snapclient":{"name":"Snapclient","protocolVersion":2,"version":"0.10.0"}}],"id":"c5da8f7a-f377-1e51-8266-c5cc61099b71","muted":false,"name":"","stream_id":"stream 1"}],"server":{"host":{"arch":"x86_64","ip":"","mac":"","name":"T400","os":"Linux Mint 17.3 Rosa"},"snapserver":{"controlProtocolVersion":1,"name":"Snapserver","protocolVersion":1,"version":"0.10.0"}},"streams":[{"id":"stream 1","status":"idle","uri":{"fragment":"","host":"","path":"/tmp/snapfifo","query":{"chunk_ms":"20","codec":"flac","name":"stream 1","sampleformat":"48000:16:2"},"raw":"pipe:///tmp/snapfifo?name=stream 1","scheme":"pipe"}},{"id":"stream 2","status":"idle","uri":{"fragment":"","host":"","path":"/tmp/snapfifo","query":{"chunk_ms":"20","codec":"flac","name":"stream 2","sampleformat":"48000:16:2"},"raw":"pipe:///tmp/snapfifo?name=stream 2","scheme":"pipe"}}]}}}
            // clang-format on
            auto notification = snapcast::rpc::encodeNotification(
                "Server.OnUpdate", snapcast::rpc::ServerUpdateNotification{.server = snapcast::rpc::buildServerStatusDto(getStreamsRaw())});
            controlServer_->send(notification);
        }
        else
        {
            // clang-format off
            // Notification: {"jsonrpc":"2.0","method":"Client.OnConnect","params":{"client":{"config":{"instance":1,"latency":0,"name":"","volume":{"muted":false,"percent":81}},"connected":true,"host":{"arch":"x86_64","ip":"192.168.0.54","mac":"00:21:6a:7d:74:fc","name":"T400","os":"Linux Mint 17.3 Rosa"},"id":"00:21:6a:7d:74:fc","lastSeen":{"sec":1488025524,"usec":876332},"snapclient":{"name":"Snapclient","protocolVersion":2,"version":"0.10.0"}},"id":"00:21:6a:7d:74:fc"}}
            // clang-format on
            auto notification = snapcast::rpc::encodeNotification(
                "Client.OnConnect", snapcast::rpc::ClientEventNotification{.id = client->id, .client = snapcast::rpc::toClientDto(*client)});
            controlServer_->send(notification);
        }
        //		cout << Config::instance().getServerStatus(streamManager_->toJson()).dump(4) << "\n";
        //		cout << group->toJson().dump(4) << "\n";
    }
}


void Server::saveConfig(const std::chrono::milliseconds& deferred)
{
    static std::mutex mutex;
    std::lock_guard<std::mutex> lock(mutex);
    config_timer_.cancel();
    config_timer_.expires_after(deferred);
    config_timer_.async_wait([](const boost::system::error_code& ec)
    {
        if (!ec)
        {
            LOG(DEBUG, LOG_TAG) << "Saving config\n";
            Config::instance().save();
        }
    });
}


void Server::start()
{
    try
    {
        controlServer_ = std::make_unique<ControlServer>(io_context_, settings_, this);
        streamServer_ = std::make_unique<StreamServer>(io_context_, settings_, this);
        streamManager_ = std::make_unique<StreamManager>(this, io_context_, settings_);

        // Add normal sources first
        for (const auto& sourceUri : settings_.stream.sources)
        {
            StreamUri streamUri(sourceUri);
            if (streamUri.scheme == "meta")
                continue;
            PcmStreamPtr stream = streamManager_->addStream(streamUri, PcmStream::Source::config);
            if (stream)
                LOG(INFO, LOG_TAG) << "Stream: " << stream->getUri().toJson() << "\n";
        }
        // Add meta sources second
        for (const auto& sourceUri : settings_.stream.sources)
        {
            StreamUri streamUri(sourceUri);
            if (streamUri.scheme != "meta")
                continue;
            PcmStreamPtr stream = streamManager_->addStream(streamUri, PcmStream::Source::config);
            if (stream)
                LOG(INFO, LOG_TAG) << "Stream: " << stream->getUri().toJson() << "\n";
        }

        // Validate the default source if set
        if (settings_.stream.default_source.has_value() && streamManager_->getStream(settings_.stream.default_source.value()) == nullptr)
            throw SnapException("Default stream source: '" + settings_.stream.default_source.value() + "' not found");

        streamManager_->start();
        controlServer_->start();
        streamServer_->start();
    }
    catch (const std::exception& e)
    {
        LOG(NOTICE, LOG_TAG) << "Server::start: " << e.what() << "\n";
        stop();
        throw;
    }
}


void Server::stop()
{
    if (streamManager_)
    {
        streamManager_->stop();
        streamManager_ = nullptr;
    }

    if (controlServer_)
    {
        controlServer_->stop();
        controlServer_ = nullptr;
    }

    if (streamServer_)
    {
        streamServer_->stop();
        streamServer_ = nullptr;
    }
}
