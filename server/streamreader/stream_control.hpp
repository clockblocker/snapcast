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
#include "server_settings.hpp"

// 3rd party headers
#include <boost/asio/any_io_executor.hpp>
#if BOOST_VERSION >= 108800
#include <boost/process/v1/child.hpp>
#include <boost/process/v1/io.hpp>
#include <boost/process/v1/start_dir.hpp>
#include <boost/process/v1/system.hpp>
#else
#include <boost/process.hpp>
#endif
#include <rfl.hpp>
#include <rfl/json.hpp>
#include <rfl/rpc.hpp>
#include <rfl/rpc/jsonrpc.hpp>

// standard headers
#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>


namespace bp = boost::process;

namespace streamreader
{

/// JSON-RPC 2.0 request exchanged with a stream control plugin.
struct PluginRequest
{
    rfl::rpc::RequestId id;
    std::string method;
    std::optional<rfl::json::Raw> params = std::nullopt;
};

/// JSON-RPC 2.0 notification received from a stream control plugin.
struct PluginNotification
{
    std::string method;
    std::optional<rfl::json::Raw> params = std::nullopt;
};

/// JSON-RPC 2.0 error object received in a plugin response.
struct PluginError
{
    int code = 0;
    std::string message;
    std::optional<rfl::json::Raw> data = std::nullopt;
};

/// JSON-RPC 2.0 response received from a stream control plugin.
struct PluginResponse
{
    rfl::rpc::RequestId id;
    std::optional<rfl::json::Raw> result = std::nullopt;
    std::optional<PluginError> error = std::nullopt;
};

/// Encodes a PluginRequest as a JSON-RPC 2.0 wire string.
std::string encodePluginRequest(const PluginRequest& request);

/// Stream control base class
/// Controls a stream via "command" (play, pause, next, ...)
/// Provides status information (playback status, position, metadata, ...)
class StreamControl
{
public:
    /// Request handler coming from the plugin
    using OnRequest = std::function<void(const PluginRequest& request)>;
    /// Notification handler coming from the plugin
    using OnNotification = std::function<void(const PluginNotification& notification)>;
    /// Response handler coming from the plugin
    using OnResponse = std::function<void(const PluginResponse& response)>;
    /// Log handler coming from the plugin
    using OnLog = std::function<void(std::string message)>;

    /// c'tor
    explicit StreamControl(const boost::asio::any_io_executor& executor);
    /// d'tor
    virtual ~StreamControl() = default;

    /// Start the stream control, calls abstract "doStart"
    void start(const std::string& stream_id, const ServerSettings& server_setttings, OnNotification&& notification_handler, OnRequest&& request_handler,
               OnLog&& log_handler);

    /// Issue a command to the stream, calls abstract "doCommand"
    void command(const PluginRequest& request, OnResponse&& response_handler);

protected:
    /// abstract "command" interface: send a json request to the plugin
    virtual void doCommand(const PluginRequest& request) = 0;
    /// abstract "start" interface: starts and initializes the plugin
    virtual void doStart(const std::string& stream_id, const ServerSettings& server_setttings) = 0;

    /// a @p json message has been received from the plugin
    void onReceive(const std::string& json_str);
    /// a @p message log request has been received from the plugin
    void onLog(std::string message);

    /// asio executor
    boost::asio::any_io_executor executor_;

private:
    OnRequest request_handler_;
    OnNotification notification_handler_;
    OnLog log_handler_;

    std::map<rfl::rpc::RequestId, OnResponse> request_callbacks_;
};


/// Script based stream control
/// Executes a script (e.g. Python) and communicates via stdout/stdin with the script
class ScriptStreamControl : public StreamControl
{
public:
    /// c'tor
    ScriptStreamControl(const boost::asio::any_io_executor& executor, const std::filesystem::path& plugin_dir, std::string script, std::string params);
    /// d'tor
    virtual ~ScriptStreamControl() = default;

private:
    /// Send a message to stdin of the process
    void doCommand(const PluginRequest& request) override;
    void doStart(const std::string& stream_id, const ServerSettings& server_setttings) override;

    void stderrReadLine();
    void stdoutReadLine();

    bp::child process_;
    bp::pipe pipe_stdout_;
    bp::pipe pipe_stderr_;
    std::unique_ptr<boost::asio::posix::stream_descriptor> stream_stdout_;
    std::unique_ptr<boost::asio::posix::stream_descriptor> stream_stderr_;
    boost::asio::streambuf streambuf_stdout_;
    boost::asio::streambuf streambuf_stderr_;

    std::string script_;
    std::string params_;
    bp::opstream in_;
};

} // namespace streamreader
