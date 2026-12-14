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

// local headers
#include "common/base64.h"
#include "common/json.hpp"
#include "common/stream_uri.hpp"
#include "server/authinfo.hpp"
#include "server/config.hpp"
#include "server/control_requests.hpp"
#include "server/server_settings.hpp"
#include "server/streamreader/control_error.hpp"
#include "server/streamreader/stream_control.hpp"

// 3rd party headers
#include <boost/asio/io_context.hpp>
#include <catch2/catch_test_macros.hpp>

// standard headers
#include <filesystem>
#include <fstream>
#include <map>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

using nlohmann::json;

namespace
{

struct MockControlBackend : public snapcast::rpc::ControlBackend
{
    ServerSettings settings;
    std::set<std::string> streams{"stream-1", "stream-2"};
    std::vector<std::string> updated_clients;
    std::vector<std::pair<std::string, std::string>> assigned_streams;
    std::vector<std::string> cleared_clients;

    struct PendingControl
    {
        std::string stream_id;
        std::string command;
        std::optional<float> value;
        StreamResultHandler handler;
    };

    struct PendingProperty
    {
        std::string stream_id;
        std::string property;
        snapcast::rpc::StreamPropertyValue value;
        StreamResultHandler handler;
    };

    bool async_mode = false;
    snapcast::ErrorCode sync_control_result{};
    snapcast::ErrorCode sync_property_result{};
    std::vector<PendingControl> pending_controls;
    std::vector<PendingProperty> pending_properties;
    bool throw_on_add = false;

    const ServerSettings& getSettings() const override
    {
        return settings;
    }

    void updateClientSettings(const ClientInfoPtr& client) override
    {
        updated_clients.push_back(client->id);
    }

    void assignClientStream(const std::string& client_id, const std::string& stream_id) override
    {
        assigned_streams.emplace_back(client_id, stream_id);
    }

    void clearClientStream(const std::string& client_id) override
    {
        cleared_clients.push_back(client_id);
    }

    bool hasStream(const std::string& id) const override
    {
        return streams.count(id) != 0;
    }

    std::string addStream(const std::string& uri) override
    {
        if (throw_on_add)
            throw std::runtime_error("Simulated stream add failure");
        StreamUri parsed(uri);
        std::string name = parsed.getQuery("name");
        if (name.empty())
            return {};
        streams.insert(name);
        return name;
    }

    bool removeStream(const std::string& id) override
    {
        return streams.erase(id) > 0;
    }

    rfl::json::Raw getStreamsRaw() const override
    {
        json arr = json::array();
        for (const auto& s : streams)
        {
            arr.push_back({{"id", s}, {"status", "idle"}});
        }
        return rfl::json::Raw::from_trusted_string(arr.dump());
    }

    void streamControl(const std::string& stream_id, const std::string& command, const std::optional<float>& value, StreamResultHandler&& handler) override
    {
        if (async_mode)
        {
            pending_controls.push_back(PendingControl{stream_id, command, value, std::move(handler)});
        }
        else
        {
            handler(sync_control_result);
        }
    }

    void streamSetProperty(const std::string& stream_id, const std::string& property, const snapcast::rpc::StreamPropertyValue& value,
                           StreamResultHandler&& handler) override
    {
        if (async_mode)
        {
            pending_properties.push_back(PendingProperty{stream_id, property, value, std::move(handler)});
        }
        else
        {
            handler(sync_property_result);
        }
    }
};

struct RpcFixture
{
    std::filesystem::path temp_dir;
    MockControlBackend backend;
    snapcast::rpc::ControlRpc rpc;
    AuthInfo auth;
    std::string group1_id;
    std::string group2_id;

    RpcFixture() : rpc(backend), auth(backend.settings.auth)
    {
        temp_dir = std::filesystem::temp_directory_path() / "snapcast_rpc_unit_test";
        std::filesystem::create_directories(temp_dir);
        backend.settings.stream.plugin_dir = temp_dir / "plugins";
        std::filesystem::create_directories(backend.settings.stream.plugin_dir);
        backend.settings.stream.bufferMs = 1000;

        auto& cfg = Config::instance();
        cfg.init(temp_dir.string());
        cfg.groups.clear();

        auto g1 = cfg.addClientInfo("client-1");
        g1->name = "Living Room";
        g1->streamId = "stream-1";
        auto c1 = g1->getClient("client-1");
        c1->config.name = "Speaker 1";
        c1->config.volume.percent = 75;
        c1->config.volume.muted = false;
        c1->config.latency = 10;
        c1->connected = true;
        c1->host.name = "host-1";
        c1->host.ip = "127.0.0.1";
        c1->host.mac = "00:11:22:33:44:55";
        c1->snapclient.name = "Snapclient";
        c1->snapclient.version = "0.35.0";
        c1->snapclient.protocolVersion = 2;
        group1_id = g1->id;

        auto g2 = cfg.addClientInfo("client-2");
        g2->name = "Kitchen";
        g2->streamId = "stream-2";
        auto c2 = g2->getClient("client-2");
        c2->config.name = "Speaker 2";
        c2->config.volume.percent = 50;
        c2->config.volume.muted = true;
        c2->connected = false;
        group2_id = g2->id;
    }

    ~RpcFixture()
    {
        Config::instance().groups.clear();
        std::error_code ec;
        std::filesystem::remove_all(temp_dir, ec);
    }

    std::pair<std::string, std::string> callSync(const std::string& frame, AuthInfo* custom_auth = nullptr)
    {
        std::string resp;
        std::string notif;
        bool called = false;
        rpc.handleMessage(frame, custom_auth ? *custom_auth : auth,
                          [&](const std::string& r, const std::string& n)
                          {
                              called = true;
                              resp = r;
                              notif = n;
                          });
        REQUIRE(called);
        return {resp, notif};
    }
};

class FakeStreamControl : public streamreader::StreamControl
{
public:
    explicit FakeStreamControl(const boost::asio::any_io_executor& ex) : StreamControl(ex)
    {
    }

    std::vector<std::string> sent_wire;

    void injectLine(const std::string& line)
    {
        onReceive(line);
    }

protected:
    void doCommand(const streamreader::PluginRequest& request) override
    {
        sent_wire.push_back(streamreader::encodePluginRequest(request));
    }

    void doStart(const std::string&, const ServerSettings&) override
    {
    }
};

} // namespace

TEST_CASE("ControlRpc Server methods and wire framing")
{
    RpcFixture f;

    SECTION("Server.GetRPCVersion handles omitted params, null params, empty object, and preserves id types")
    {
        for (const char* req : {
                 R"({"jsonrpc":"2.0","id":0,"method":"Server.GetRPCVersion"})",
                 R"({"jsonrpc":"2.0","id":"req-v","method":"Server.GetRPCVersion","params":{}})",
                 R"({"jsonrpc":"2.0","id":null,"method":"Server.GetRPCVersion","params":null})",
             })
        {
            auto [resp_str, notif] = f.callSync(req);
            REQUIRE(notif.empty());
            auto j = json::parse(resp_str);
            REQUIRE(j["jsonrpc"] == "2.0");
            REQUIRE(j["result"]["major"] == 23);
            REQUIRE(j["result"]["minor"] == 0);
            REQUIRE(j["result"]["patch"] == 0);
        }

        auto [r0, n0] = f.callSync(R"({"jsonrpc":"2.0","id":0,"method":"Server.GetRPCVersion"})");
        REQUIRE(json::parse(r0)["id"].is_number_integer());
        REQUIRE(json::parse(r0)["id"] == 0);

        auto [rs, ns] = f.callSync(R"({"jsonrpc":"2.0","id":"8","method":"Server.GetRPCVersion"})");
        REQUIRE(json::parse(rs)["id"].is_string());
        REQUIRE(json::parse(rs)["id"] == "8");
    }

    SECTION("Server.GetStatus returns reflected groups, server metadata, and streams")
    {
        auto [resp_str, notif] = f.callSync(R"({"jsonrpc":"2.0","id":1,"method":"Server.GetStatus"})");
        REQUIRE(notif.empty());
        auto j = json::parse(resp_str);
        REQUIRE(j["id"] == 1);
        const auto& srv = j["result"]["server"];
        REQUIRE(srv["groups"].size() == 2);
        REQUIRE(srv["streams"].size() == 2);
        REQUIRE(srv["server"]["snapserver"]["name"] == "Snapserver");
        REQUIRE(srv["server"]["snapserver"]["controlProtocolVersion"] == 1);
        REQUIRE(srv["server"]["host"].contains("name"));
    }

    SECTION("Server.DeleteClient removes client and emits Server.OnUpdate")
    {
        auto [resp_str, notif_str] = f.callSync(R"({"jsonrpc":"2.0","id":2,"method":"Server.DeleteClient","params":{"id":"client-2"}})");
        auto j = json::parse(resp_str);
        REQUIRE(j["result"]["server"]["groups"].size() == 1);
        REQUIRE(Config::instance().getClientInfo("client-2") == nullptr);

        REQUIRE(!notif_str.empty());
        auto nj = json::parse(notif_str);
        REQUIRE(nj["jsonrpc"] == "2.0");
        REQUIRE(!nj.contains("id"));
        REQUIRE(nj["method"] == "Server.OnUpdate");
        REQUIRE(nj["params"]["server"]["groups"].size() == 1);

        // Deleting missing client -> -32603 Internal error with data "Client not found"
        auto [err_str, err_notif] = f.callSync(R"({"jsonrpc":"2.0","id":3,"method":"Server.DeleteClient","params":{"id":"no-such-client"}})");
        REQUIRE(err_notif.empty());
        auto ej = json::parse(err_str);
        REQUIRE(ej["error"]["code"] == -32603);
        REQUIRE(ej["error"]["message"] == "Internal error");
        REQUIRE(ej["error"]["data"] == "Client not found");
    }
}

TEST_CASE("ControlRpc Client methods")
{
    RpcFixture f;

    SECTION("Client.GetStatus")
    {
        auto [resp_str, notif] = f.callSync(R"({"jsonrpc":"2.0","id":10,"method":"Client.GetStatus","params":{"id":"client-1"}})");
        REQUIRE(notif.empty());
        auto j = json::parse(resp_str);
        REQUIRE(j["result"]["client"]["id"] == "client-1");
        REQUIRE(j["result"]["client"]["config"]["name"] == "Speaker 1");
        REQUIRE(j["result"]["client"]["config"]["volume"]["percent"] == 75);
        REQUIRE(j["result"]["client"]["config"]["volume"]["muted"] == false);
        REQUIRE(j["result"]["client"]["connected"] == true);

        auto [missing, _] = f.callSync(R"({"jsonrpc":"2.0","id":11,"method":"Client.GetStatus","params":{"id":"unknown"}})");
        REQUIRE(json::parse(missing)["error"]["code"] == -32603);
        REQUIRE(json::parse(missing)["error"]["data"] == "Client not found");
    }

    SECTION("Client.SetVolume supports full and partial updates")
    {
        // Full update
        auto [r1, n1] = f.callSync(R"({"jsonrpc":"2.0","id":1,"method":"Client.SetVolume","params":{"id":"client-1","volume":{"muted":true,"percent":42}}})");
        auto j1 = json::parse(r1);
        REQUIRE(j1["result"]["volume"]["muted"] == true);
        REQUIRE(j1["result"]["volume"]["percent"] == 42);

        auto nj1 = json::parse(n1);
        REQUIRE(nj1["method"] == "Client.OnVolumeChanged");
        REQUIRE(nj1["params"]["id"] == "client-1");
        REQUIRE(nj1["params"]["volume"]["percent"] == 42);
        REQUIRE(nj1["params"]["volume"]["muted"] == true);

        // Partial update: muted only -> preserves percent == 42
        auto [r2, n2] = f.callSync(R"({"jsonrpc":"2.0","id":2,"method":"Client.SetVolume","params":{"id":"client-1","volume":{"muted":false}}})");
        auto j2 = json::parse(r2);
        REQUIRE(j2["result"]["volume"]["muted"] == false);
        REQUIRE(j2["result"]["volume"]["percent"] == 42);

        // Partial update: percent only -> preserves muted == false
        auto [r3, n3] = f.callSync(R"({"jsonrpc":"2.0","id":3,"method":"Client.SetVolume","params":{"id":"client-1","volume":{"percent":88}}})");
        auto j3 = json::parse(r3);
        REQUIRE(j3["result"]["volume"]["muted"] == false);
        REQUIRE(j3["result"]["volume"]["percent"] == 88);
        REQUIRE(f.backend.updated_clients.size() == 3);
    }

    SECTION("Client.SetLatency clamps to [-10000, bufferMs]")
    {
        auto [r1, n1] = f.callSync(R"({"jsonrpc":"2.0","id":1,"method":"Client.SetLatency","params":{"id":"client-1","latency":250}})");
        REQUIRE(json::parse(r1)["result"]["latency"] == 250);
        REQUIRE(json::parse(n1)["method"] == "Client.OnLatencyChanged");
        REQUIRE(json::parse(n1)["params"]["latency"] == 250);

        auto [r2, _2] = f.callSync(R"({"jsonrpc":"2.0","id":2,"method":"Client.SetLatency","params":{"id":"client-1","latency":99999}})");
        REQUIRE(json::parse(r2)["result"]["latency"] == 1000);

        auto [r3, _3] = f.callSync(R"({"jsonrpc":"2.0","id":3,"method":"Client.SetLatency","params":{"id":"client-1","latency":-50000}})");
        REQUIRE(json::parse(r3)["result"]["latency"] == -10000);
    }

    SECTION("Client.SetName")
    {
        auto [r1, n1] = f.callSync(R"({"jsonrpc":"2.0","id":1,"method":"Client.SetName","params":{"id":"client-1","name":"Studio"}})");
        REQUIRE(json::parse(r1)["result"]["name"] == "Studio");
        REQUIRE(json::parse(n1)["method"] == "Client.OnNameChanged");
        REQUIRE(json::parse(n1)["params"]["id"] == "client-1");
        REQUIRE(json::parse(n1)["params"]["name"] == "Studio");
    }
}

TEST_CASE("ControlRpc Group methods")
{
    RpcFixture f;

    SECTION("Group.GetStatus, Group.SetName, Group.SetMute, Group.SetStream")
    {
        auto [rs, _] = f.callSync(R"({"jsonrpc":"2.0","id":1,"method":"Group.GetStatus","params":{"id":")" + f.group1_id + R"("}})");
        auto js = json::parse(rs);
        REQUIRE(js["result"]["group"]["id"] == f.group1_id);
        REQUIRE(js["result"]["group"]["name"] == "Living Room");

        auto [rn, nn] = f.callSync(R"({"jsonrpc":"2.0","id":2,"method":"Group.SetName","params":{"id":")" + f.group1_id + R"(","name":"Lounge"}})");
        REQUIRE(json::parse(rn)["result"]["name"] == "Lounge");
        REQUIRE(json::parse(nn)["method"] == "Group.OnNameChanged");
        REQUIRE(json::parse(nn)["params"]["name"] == "Lounge");

        auto [rm, nm] = f.callSync(R"({"jsonrpc":"2.0","id":3,"method":"Group.SetMute","params":{"id":")" + f.group1_id + R"(","mute":true}})");
        REQUIRE(json::parse(rm)["result"]["mute"] == true);
        REQUIRE(json::parse(nm)["method"] == "Group.OnMute");
        REQUIRE(f.backend.updated_clients.size() == 1);

        auto [rst, nst] =
            f.callSync(R"({"jsonrpc":"2.0","id":4,"method":"Group.SetStream","params":{"id":")" + f.group1_id + R"(","stream_id":"stream-2"}})");
        REQUIRE(json::parse(rst)["result"]["stream_id"] == "stream-2");
        REQUIRE(json::parse(nst)["method"] == "Group.OnStreamChanged");
        REQUIRE(f.backend.assigned_streams.size() == 1);
        REQUIRE(f.backend.assigned_streams[0].second == "stream-2");

        auto [err_st, _err] =
            f.callSync(R"({"jsonrpc":"2.0","id":5,"method":"Group.SetStream","params":{"id":")" + f.group1_id + R"(","stream_id":"missing"}})");
        REQUIRE(json::parse(err_st)["error"]["code"] == -32603);
        REQUIRE(json::parse(err_st)["error"]["data"] == "Stream not found");
    }

    SECTION("Group.SetClients merges and splits groups")
    {
        // Merge client-2 into group1
        auto [r1, n1] =
            f.callSync(R"({"jsonrpc":"2.0","id":6,"method":"Group.SetClients","params":{"id":")" + f.group1_id + R"(","clients":["client-1","client-2"]}})");
        auto j1 = json::parse(r1);
        REQUIRE(j1["result"]["server"]["groups"].size() == 1);
        REQUIRE(j1["result"]["server"]["groups"][0]["clients"].size() == 2);
        REQUIRE(json::parse(n1)["method"] == "Server.OnUpdate");

        // Split client-2 back out into a new group
        auto [r2, n2] = f.callSync(R"({"jsonrpc":"2.0","id":7,"method":"Group.SetClients","params":{"id":")" + f.group1_id + R"(","clients":["client-1"]}})");
        auto j2 = json::parse(r2);
        REQUIRE(j2["result"]["server"]["groups"].size() == 2);
        REQUIRE(json::parse(n2)["method"] == "Server.OnUpdate");
    }
}

TEST_CASE("ControlRpc Stream methods (sync & async)")
{
    RpcFixture f;

    SECTION("Stream.AddStream and Stream.RemoveStream")
    {
        auto [r_add, n_add] =
            f.callSync(R"({"jsonrpc":"2.0","id":1,"method":"Stream.AddStream","params":{"streamUri":"pipe:///tmp/test?name=stream-3"}})");
        REQUIRE(json::parse(r_add)["result"]["id"] == "stream-3");
        REQUIRE(json::parse(n_add)["method"] == "Server.OnUpdate");
        REQUIRE(f.backend.hasStream("stream-3"));

        // controlscript path traversal rejected with -32602
        auto [r_bad_path, _bp] = f.callSync(
            R"({"jsonrpc":"2.0","id":2,"method":"Stream.AddStream","params":{"streamUri":"pipe:///tmp/test?name=s4&controlscript=../../etc/passwd"}})");
        REQUIRE(json::parse(r_bad_path)["error"]["code"] == -32602);

        // nonexistent controlscript inside plugin_dir rejected with -32602
        auto [r_missing_script, _ms] = f.callSync(
            R"({"jsonrpc":"2.0","id":3,"method":"Stream.AddStream","params":{"streamUri":"pipe:///tmp/test?name=s4&controlscript=missing.py"}})");
        REQUIRE(json::parse(r_missing_script)["error"]["code"] == -32602);

        // existing controlscript inside plugin_dir accepted
        {
            std::ofstream ofs(f.backend.settings.stream.plugin_dir / "ok_plugin.py");
            ofs << "#!/usr/bin/env python3\n";
        }
        auto [r_ok_script, _os] = f.callSync(
            R"({"jsonrpc":"2.0","id":4,"method":"Stream.AddStream","params":{"streamUri":"pipe:///tmp/test?name=stream-4&controlscript=ok_plugin.py"}})");
        REQUIRE(json::parse(r_ok_script)["result"]["id"] == "stream-4");

        // Backend exception mapped to -32603 Internal error with data
        f.backend.throw_on_add = true;
        auto [r_exc, _exc] = f.callSync(R"({"jsonrpc":"2.0","id":5,"method":"Stream.AddStream","params":{"streamUri":"pipe:///tmp/test?name=boom"}})");
        REQUIRE(json::parse(r_exc)["error"]["code"] == -32603);
        REQUIRE(json::parse(r_exc)["error"]["data"] == "Simulated stream add failure");
        f.backend.throw_on_add = false;

        // Stream.RemoveStream clears group streamId & notifies clients
        auto [r_rem, n_rem] = f.callSync(R"({"jsonrpc":"2.0","id":6,"method":"Stream.RemoveStream","params":{"id":"stream-1"}})");
        REQUIRE(json::parse(r_rem)["result"]["id"] == "stream-1");
        REQUIRE(json::parse(n_rem)["method"] == "Server.OnUpdate");
        REQUIRE(Config::instance().getGroup(f.group1_id)->streamId.empty());
        REQUIRE(f.backend.cleared_clients == std::vector<std::string>{"client-1"});

        // Removing missing stream -> -32602
        auto [r_rem_missing, _rm] = f.callSync(R"({"jsonrpc":"2.0","id":7,"method":"Stream.RemoveStream","params":{"id":"stream-1"}})");
        REQUIRE(json::parse(r_rem_missing)["error"]["code"] == -32602);
    }

    SECTION("Stream.Control sync validation and error codes")
    {
        f.backend.sync_control_result = snapcast::ErrorCode{ControlErrc::can_not_control};
        auto [r_err, _] = f.callSync(R"({"jsonrpc":"2.0","id":1,"method":"Stream.Control","params":{"id":"stream-1","command":"next"}})");
        auto j = json::parse(r_err);
        REQUIRE(j["error"]["code"] == 1);
        REQUIRE(j["error"]["message"] == "Stream can not be controlled");
        REQUIRE(!j["error"].contains("data"));

        // setPosition without position -> -32602
        auto [r_pos, _p] = f.callSync(R"({"jsonrpc":"2.0","id":2,"method":"Stream.Control","params":{"id":"stream-1","command":"setPosition"}})");
        REQUIRE(json::parse(r_pos)["error"]["code"] == -32602);

        // seek without offset -> -32602
        auto [r_seek, _s] = f.callSync(R"({"jsonrpc":"2.0","id":3,"method":"Stream.Control","params":{"id":"stream-1","command":"seek","params":{}}})");
        REQUIRE(json::parse(r_seek)["error"]["code"] == -32602);

        // unsupported command -> -32602
        auto [r_cmd, _c] = f.callSync(R"({"jsonrpc":"2.0","id":4,"method":"Stream.Control","params":{"id":"stream-1","command":"eject"}})");
        REQUIRE(json::parse(r_cmd)["error"]["code"] == -32602);

        // unknown stream -> -32603
        auto [r_ms, _m] = f.callSync(R"({"jsonrpc":"2.0","id":5,"method":"Stream.Control","params":{"id":"nope","command":"play"}})");
        REQUIRE(json::parse(r_ms)["error"]["code"] == -32603);
        REQUIRE(json::parse(r_ms)["error"]["data"] == "Stream not found");
    }

    SECTION("Stream.SetProperty polymorphic value type checks")
    {
        f.backend.sync_property_result = {};
        auto [r1, _1] = f.callSync(R"({"jsonrpc":"2.0","id":1,"method":"Stream.SetProperty","params":{"id":"stream-1","property":"loopStatus","value":"track"}})");
        REQUIRE(json::parse(r1)["result"] == "ok");

        auto [r2, _2] = f.callSync(R"({"jsonrpc":"2.0","id":2,"method":"Stream.SetProperty","params":{"id":"stream-1","property":"shuffle","value":true}})");
        REQUIRE(json::parse(r2)["result"] == "ok");

        auto [r3, _3] = f.callSync(R"({"jsonrpc":"2.0","id":3,"method":"Stream.SetProperty","params":{"id":"stream-1","property":"volume","value":80}})");
        REQUIRE(json::parse(r3)["result"] == "ok");

        auto [r4, _4] = f.callSync(R"({"jsonrpc":"2.0","id":4,"method":"Stream.SetProperty","params":{"id":"stream-1","property":"mute","value":false}})");
        REQUIRE(json::parse(r4)["result"] == "ok");

        auto [r5, _5] = f.callSync(R"({"jsonrpc":"2.0","id":5,"method":"Stream.SetProperty","params":{"id":"stream-1","property":"rate","value":1.25}})");
        REQUIRE(json::parse(r5)["result"] == "ok");

        // Invalid types & values -> -32602
        REQUIRE(json::parse(f.callSync(R"({"jsonrpc":"2.0","id":6,"method":"Stream.SetProperty","params":{"id":"stream-1","property":"loopStatus","value":"bogus"}})").first)["error"]["code"] == -32602);
        REQUIRE(json::parse(f.callSync(R"({"jsonrpc":"2.0","id":7,"method":"Stream.SetProperty","params":{"id":"stream-1","property":"shuffle","value":1}})")
                                .first)["error"]["code"] == -32602);
        REQUIRE(json::parse(f.callSync(R"({"jsonrpc":"2.0","id":8,"method":"Stream.SetProperty","params":{"id":"stream-1","property":"volume","value":50.5}})")
                                .first)["error"]["code"] == -32602);
        REQUIRE(json::parse(f.callSync(R"({"jsonrpc":"2.0","id":9,"method":"Stream.SetProperty","params":{"id":"stream-1","property":"mute","value":"yes"}})")
                                .first)["error"]["code"] == -32602);
        REQUIRE(json::parse(f.callSync(R"({"jsonrpc":"2.0","id":10,"method":"Stream.SetProperty","params":{"id":"stream-1","property":"rate","value":"fast"}})")
                                .first)["error"]["code"] == -32602);
        REQUIRE(json::parse(f.callSync(R"({"jsonrpc":"2.0","id":11,"method":"Stream.SetProperty","params":{"id":"stream-1","property":"unknown","value":1}})")
                                .first)["error"]["code"] == -32602);
    }

    SECTION("Stream.Control and Stream.SetProperty true asynchronous completion")
    {
        f.backend.async_mode = true;

        std::string resp;
        bool done = false;
        f.rpc.handleMessage(R"({"jsonrpc":"2.0","id":"async-1","method":"Stream.Control","params":{"id":"stream-1","command":"seek","params":{"offset":12.5}}})",
                            f.auth,
                            [&](const std::string& r, const std::string&)
                            {
                                done = true;
                                resp = r;
                            });
        REQUIRE(!done);
        REQUIRE(f.backend.pending_controls.size() == 1);
        REQUIRE(f.backend.pending_controls[0].command == "seek");
        REQUIRE(f.backend.pending_controls[0].value.value() == 12.5f);

        // Complete asynchronously with success
        f.backend.pending_controls[0].handler({});
        REQUIRE(done);
        auto j = json::parse(resp);
        REQUIRE(j["id"] == "async-1");
        REQUIRE(j["result"] == "ok");

        // Async error completion on Stream.SetProperty
        done = false;
        resp.clear();
        f.rpc.handleMessage(R"({"jsonrpc":"2.0","id":99,"method":"Stream.SetProperty","params":{"id":"stream-1","property":"mute","value":true}})", f.auth,
                            [&](const std::string& r, const std::string&)
                            {
                                done = true;
                                resp = r;
                            });
        REQUIRE(!done);
        REQUIRE(f.backend.pending_properties.size() == 1);
        f.backend.pending_properties[0].handler({ControlErrc::can_control_is_false});
        REQUIRE(done);
        auto jerr = json::parse(resp);
        REQUIRE(jerr["id"] == 99);
        REQUIRE(jerr["error"]["code"] == 7);
        REQUIRE(jerr["error"]["message"] == "Stream property canControl is false");
    }
}

TEST_CASE("ControlRpc batches, notifications, and error handling")
{
    RpcFixture f;

    SECTION("Parse error, invalid request, unknown method, invalid params")
    {
        REQUIRE(json::parse(f.callSync("{not valid json").first)["error"]["code"] == -32700);
        REQUIRE(json::parse(f.callSync("[]").first)["error"]["code"] == -32600);
        REQUIRE(json::parse(f.callSync("{}").first)["error"]["code"] == -32600);
        REQUIRE(json::parse(f.callSync("123").first)["error"]["code"] == -32600);
        REQUIRE(json::parse(f.callSync(R"({"jsonrpc":"1.0","id":1,"method":"Server.GetRPCVersion"})").first)["error"]["code"] == -32600);
        REQUIRE(json::parse(f.callSync(R"({"jsonrpc":"2.0","id":true,"method":"Server.GetRPCVersion"})").first)["error"]["code"] == -32600);
        REQUIRE(json::parse(f.callSync(R"({"jsonrpc":"2.0","id":1,"method":"NoSuch.Method"})").first)["error"]["code"] == -32601);
        REQUIRE(json::parse(f.callSync(R"({"jsonrpc":"2.0","id":1,"method":"Client.SetName","params":{"id":"client-1"}})").first)["error"]["code"] == -32602);
    }

    SECTION("Incoming JSON-RPC notification executes without response")
    {
        auto [resp, notif] = f.callSync(R"({"jsonrpc":"2.0","method":"Client.SetName","params":{"id":"client-1","name":"RenamedViaNotif"}})");
        REQUIRE(resp.empty());
        REQUIRE(Config::instance().getClientInfo("client-1")->config.name == "RenamedViaNotif");
        REQUIRE(json::parse(notif)["method"] == "Client.OnNameChanged");
    }

    SECTION("Synchronous batch produces batch response and batch notification")
    {
        const std::string batch_req = R"([
            {"jsonrpc":"2.0","id":1,"method":"Client.SetVolume","params":{"id":"client-1","volume":{"percent":33}}},
            {"jsonrpc":"2.0","method":"Client.SetName","params":{"id":"client-2","name":"Kitchen 2"}},
            {"jsonrpc":"2.0","id":2,"method":"Client.SetVolume","params":{"id":"client-2","volume":{"muted":false}}},
            {"invalid":true}
        ])";
        auto [resp, notif] = f.callSync(batch_req);
        auto rj = json::parse(resp);
        REQUIRE(rj.is_array());
        REQUIRE(rj.size() == 3); // notification omitted
        REQUIRE(rj[0]["id"] == 1);
        REQUIRE(rj[0]["result"]["volume"]["percent"] == 33);
        REQUIRE(rj[1]["id"] == 2);
        REQUIRE(rj[1]["result"]["volume"]["muted"] == false);
        REQUIRE(rj[2]["error"]["code"] == -32600);

        auto nj = json::parse(notif);
        REQUIRE(nj.is_array());
        REQUIRE(nj.size() == 3);
        REQUIRE(nj[0]["method"] == "Client.OnVolumeChanged");
        REQUIRE(nj[1]["method"] == "Client.OnNameChanged");
        REQUIRE(nj[2]["method"] == "Client.OnVolumeChanged");
    }

    SECTION("Mixed sync and async batch resolves out-of-order and preserves slot ordering")
    {
        f.backend.async_mode = true;
        const std::string batch_req = R"([
            {"jsonrpc":"2.0","id":1,"method":"Server.GetRPCVersion"},
            {"jsonrpc":"2.0","id":2,"method":"Stream.Control","params":{"id":"stream-1","command":"play"}},
            {"jsonrpc":"2.0","id":3,"method":"Stream.SetProperty","params":{"id":"stream-1","property":"shuffle","value":true}},
            {"jsonrpc":"2.0","id":4,"method":"Client.SetName","params":{"id":"client-1","name":"Updated"}}
        ])";

        std::string resp;
        std::string notif;
        bool done = false;
        f.rpc.handleMessage(batch_req, f.auth,
                            [&](const std::string& r, const std::string& n)
                            {
                                done = true;
                                resp = r;
                                notif = n;
                            });
        REQUIRE(!done);
        REQUIRE(f.backend.pending_controls.size() == 1);
        REQUIRE(f.backend.pending_properties.size() == 1);

        // Complete second async call FIRST (out of order)
        f.backend.pending_properties[0].handler({ControlErrc::can_control_is_false});
        REQUIRE(!done);

        // Complete first async call SECOND
        f.backend.pending_controls[0].handler({});
        REQUIRE(done);

        auto rj = json::parse(resp);
        REQUIRE(rj.is_array());
        REQUIRE(rj.size() == 4);
        REQUIRE(rj[0]["id"] == 1);
        REQUIRE(rj[0]["result"]["major"] == 23);
        REQUIRE(rj[1]["id"] == 2);
        REQUIRE(rj[1]["result"] == "ok");
        REQUIRE(rj[2]["id"] == 3);
        REQUIRE(rj[2]["error"]["code"] == 7);
        REQUIRE(rj[3]["id"] == 4);
        REQUIRE(rj[3]["result"]["name"] == "Updated");

        auto nj = json::parse(notif);
        REQUIRE(nj.is_array());
        REQUIRE(nj.size() == 1);
        REQUIRE(nj[0]["method"] == "Client.OnNameChanged");
    }
}

TEST_CASE("ControlRpc Authentication, Authorization, and General.GetRPCCommands")
{
    RpcFixture f;
    f.backend.settings.auth.enabled = true;
    f.backend.settings.auth.init({"viewer:Server.GetStatus,Client.GetStatus,Client.SetVolume,-Client.SetName"}, {"alice:secret:viewer"});
    AuthInfo session_auth(f.backend.settings.auth);

    // Unauthenticated calls -> 401
    auto [unauth_status, _1] = f.callSync(R"({"jsonrpc":"2.0","id":1,"method":"Server.GetStatus"})", &session_auth);
    REQUIRE(json::parse(unauth_status)["error"]["code"] == 401);
    REQUIRE(json::parse(unauth_status)["error"]["message"] == "Unauthorized");

    auto [unauth_cmds, _2] = f.callSync(R"({"jsonrpc":"2.0","id":2,"method":"General.GetRPCCommands"})", &session_auth);
    REQUIRE(json::parse(unauth_cmds)["error"]["code"] == 401);

    // Failed auth -> AuthErrc::wrong_password (4)
    auto [bad_pw, _3] = f.callSync(R"({"jsonrpc":"2.0","id":3,"method":"Server.Authenticate","params":{"scheme":"Plain","param":"alice:wrong"}})", &session_auth);
    REQUIRE(json::parse(bad_pw)["error"]["code"] == static_cast<int>(AuthErrc::wrong_password));

    // Successful Basic auth mutates session_auth
    auto [ok_auth, _4] = f.callSync(
        R"({"jsonrpc":"2.0","id":4,"method":"Server.Authenticate","params":{"scheme":"Basic","param":")" + base64_encode("alice:secret") + R"("}})",
        &session_auth);
    REQUIRE(json::parse(ok_auth)["result"] == "ok");
    REQUIRE(session_auth.isAuthenticated());

    // Permitted method succeeds
    auto [ok_status, _5] = f.callSync(R"({"jsonrpc":"2.0","id":5,"method":"Server.GetStatus"})", &session_auth);
    REQUIRE(json::parse(ok_status).contains("result"));

    // Denied method -> 403 Forbidden
    auto [forbid_name, _6] =
        f.callSync(R"({"jsonrpc":"2.0","id":6,"method":"Client.SetName","params":{"id":"client-1","name":"Denied"}})", &session_auth);
    REQUIRE(json::parse(forbid_name)["error"]["code"] == 403);
    REQUIRE(json::parse(forbid_name)["error"]["message"] == "Forbidden");

    // General.GetRPCCommands succeeds for authenticated user (requires.authorization == false)
    auto [cmds_str, _7] = f.callSync(R"({"jsonrpc":"2.0","id":7,"method":"General.GetRPCCommands"})", &session_auth);
    auto cj = json::parse(cmds_str);
    const auto& cmds = cj["result"]["commands"];
    REQUIRE(cmds.size() == 18);

    // Verify alphabetical sort & permissions & description fields
    std::map<std::string, json> by_method;
    std::string prev;
    for (const auto& cmd : cmds)
    {
        std::string m = cmd["method"];
        REQUIRE(m > prev);
        prev = m;
        by_method[m] = cmd;
    }
    REQUIRE(by_method["Server.Authenticate"]["requires"]["authentication"] == false);
    REQUIRE(by_method["Server.Authenticate"]["requires"]["authorization"] == false);
    REQUIRE(by_method["Server.Authenticate"]["hasPermission"] == true);

    REQUIRE(by_method["General.GetRPCCommands"]["requires"]["authentication"] == true);
    REQUIRE(by_method["General.GetRPCCommands"]["requires"]["authorization"] == false);
    REQUIRE(by_method["General.GetRPCCommands"]["hasPermission"] == true);
    REQUIRE(by_method["General.GetRPCCommands"]["description"]["return"] == json::array({"array", "List of RPC commands"}));
    REQUIRE(!by_method["General.GetRPCCommands"]["description"].contains("parameters"));

    REQUIRE(by_method["Server.GetStatus"]["hasPermission"] == true);
    REQUIRE(by_method["Client.SetVolume"]["hasPermission"] == true);
    REQUIRE(by_method["Client.SetName"]["hasPermission"] == false);
    REQUIRE(!by_method["Server.GetStatus"]["description"].contains("return"));
}

TEST_CASE("ControlRpc outgoing notifications and rfl::rpc manifest export")
{
    RpcFixture f;

    SECTION("encodeNotification produces valid JSON-RPC 2.0 notifications")
    {
        auto client = Config::instance().getClientInfo("client-1");
        auto n = snapcast::rpc::encodeNotification("Client.OnConnect",
                                                   snapcast::rpc::ClientEventNotification{.id = client->id, .client = snapcast::rpc::toClientDto(*client)});
        auto j = json::parse(n);
        REQUIRE(j["jsonrpc"] == "2.0");
        REQUIRE(!j.contains("id"));
        REQUIRE(j["method"] == "Client.OnConnect");
        REQUIRE(j["params"]["id"] == "client-1");
        REQUIRE(j["params"]["client"]["config"]["name"] == "Speaker 1");
    }

    SECTION("to_manifest exports all 18 procedures cleanly")
    {
        const std::string manifest_str = snapcast::rpc::ControlRpc::manifestJson();
        auto m = json::parse(manifest_str);
        REQUIRE(m["$schema"] == "https://json-schema.org/draft/2020-12/schema");
        REQUIRE(m["procedures"].size() == 18);
        REQUIRE(manifest_str.find("__tagged") == std::string::npos);
        REQUIRE(manifest_str.find("rfl__Nothing") == std::string::npos);

        // Verify Client.GetStatus and Server.GetStatus shapes
        std::map<std::string, json> procs;
        for (const auto& p : m["procedures"])
            procs[p["name"]] = p;
        REQUIRE(procs.count("Client.GetStatus") == 1);
        REQUIRE(procs["Client.GetStatus"]["kind"] == "unary");
        REQUIRE(procs["Server.GetStatus"]["payload"].is_null());
        REQUIRE(procs["Stream.Control"]["success"]["type"] == "string");
    }
}

TEST_CASE("StreamControl bidirectional JSON-RPC 2.0")
{
    boost::asio::io_context ioc;
    FakeStreamControl ctrl(ioc.get_executor());

    std::vector<streamreader::PluginNotification> notifications;
    std::vector<streamreader::PluginRequest> requests;
    std::vector<std::string> logs;

    ServerSettings settings;
    ctrl.start("test-stream", settings,
               [&](const streamreader::PluginNotification& n) { notifications.push_back(n); },
               [&](const streamreader::PluginRequest& r) { requests.push_back(r); },
               [&](std::string l) { logs.push_back(std::move(l)); });

    // Outgoing request without params omits "params"
    std::optional<streamreader::PluginResponse> resp1;
    ctrl.command({rfl::rpc::RequestId(1), "Plugin.Stream.Player.GetProperties"}, [&](const streamreader::PluginResponse& r) { resp1 = r; });

    // Outgoing request with params includes "params"
    std::optional<streamreader::PluginResponse> resp2;
    ctrl.command({rfl::rpc::RequestId(2), "Plugin.Stream.Player.Control", rfl::json::Raw::from_trusted_string(R"({"command":"next"})")},
                 [&](const streamreader::PluginResponse& r) { resp2 = r; });

    // Outgoing request for testing `"result": null`
    std::optional<streamreader::PluginResponse> resp3;
    ctrl.command({rfl::rpc::RequestId("str-3"), "Plugin.Stream.Player.SetProperty", rfl::json::Raw::from_trusted_string(R"({"mute":true})")},
                 [&](const streamreader::PluginResponse& r) { resp3 = r; });

    ioc.run();

    REQUIRE(ctrl.sent_wire.size() == 3);
    auto w1 = json::parse(ctrl.sent_wire[0]);
    REQUIRE(w1["jsonrpc"] == "2.0");
    REQUIRE(w1["id"] == 1);
    REQUIRE(w1["method"] == "Plugin.Stream.Player.GetProperties");
    REQUIRE(!w1.contains("params"));

    auto w2 = json::parse(ctrl.sent_wire[1]);
    REQUIRE(w2["id"] == 2);
    REQUIRE(w2["params"]["command"] == "next");

    // Inject responses (object result, error response, null result)
    ctrl.injectLine(R"({"jsonrpc":"2.0","id":1,"result":{"canControl":true,"canPlay":true}})");
    REQUIRE(resp1.has_value());
    REQUIRE(!resp1->error.has_value());
    REQUIRE(resp1->result.has_value());
    REQUIRE(json::parse(resp1->result->str())["canControl"] == true);

    ctrl.injectLine(R"({"jsonrpc":"2.0","id":2,"error":{"code":2,"message":"Cannot skip","data":"end of playlist"}})");
    REQUIRE(resp2.has_value());
    REQUIRE(resp2->error.has_value());
    REQUIRE(resp2->error->code == 2);
    REQUIRE(resp2->error->message == "Cannot skip");
    REQUIRE(resp2->error->data.has_value());

    ctrl.injectLine(R"({"jsonrpc":"2.0","id":"str-3","result":null})");
    REQUIRE(resp3.has_value());
    REQUIRE(!resp3->error.has_value());
    REQUIRE(resp3->result.has_value());
    REQUIRE(resp3->result->str() == "null");

    // Inject notifications and requests from plugin
    ctrl.injectLine(R"({"jsonrpc":"2.0","method":"Plugin.Stream.Ready"})");
    ctrl.injectLine(R"({"jsonrpc":"2.0","method":"Plugin.Stream.Log","params":{"severity":"Info","message":"hello"}})");
    ctrl.injectLine(R"({"jsonrpc":"2.0","id":42,"method":"Plugin.Host.Ping","params":{"k":"v"}})");
    ctrl.injectLine("{malformed json");
    ctrl.injectLine(R"({"jsonrpc":"1.0","method":"BadVersion"})");

    REQUIRE(notifications.size() == 2);
    REQUIRE(notifications[0].method == "Plugin.Stream.Ready");
    REQUIRE(!notifications[0].params.has_value());
    REQUIRE(notifications[1].method == "Plugin.Stream.Log");
    REQUIRE(notifications[1].params.has_value());

    REQUIRE(requests.size() == 1);
    REQUIRE(requests[0].id == rfl::rpc::RequestId(42));
    REQUIRE(requests[0].method == "Plugin.Host.Ping");
}
