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
#include "stream_control.hpp"

// local headers
#include "common/aixlog.hpp"
#include "common/snap_exception.hpp"
#include "common/utils/file_utils.hpp"

// 3rd party headers
#include <boost/asio/post.hpp>
#include <boost/asio/read_until.hpp>

// standard headers
#include <memory>
#include <sstream>

#if __has_include(<yyjson.h>)
#include <yyjson.h>
#else
#include <rfl/thirdparty/yyjson.h>
#endif


using namespace std;

namespace streamreader
{

static constexpr auto LOG_TAG = "Script";

namespace detail
{

// Separate no-params request envelope needed because rfl::rpc::jsonrpc::encode_request
// only offers a 3-argument overload that always emits a "params" field.
struct RequestNoParamsEnvelope
{
    rfl::Literal<"2.0"> jsonrpc{};
    rfl::json::Raw id{};
    std::string method{};
};

// Bidirectional JSON-RPC 2.0 frame struct needed because rfl::rpc::jsonrpc is
// server-only and provides no client-side response decoder or peer demuxer.
struct IncomingPluginFrame
{
    std::optional<std::string> jsonrpc = std::nullopt;
    std::optional<rfl::json::Raw> id = std::nullopt;
    std::optional<std::string> method = std::nullopt;
    std::optional<rfl::json::Raw> params = std::nullopt;
    std::optional<rfl::json::Raw> result = std::nullopt;
    std::optional<PluginError> error = std::nullopt;
};

} // namespace detail

namespace
{

using detail::IncomingPluginFrame;
using detail::RequestNoParamsEnvelope;

// Distinguishes `"result": null` (present JSON null) from absent `"result"`,
// since std::optional<rfl::json::Raw> collapses JSON null into std::nullopt.
bool hasResultKey(const std::string& json_str)
{
    yyjson_doc* doc = yyjson_read(json_str.data(), json_str.size(), 0);
    if (!doc)
        return false;
    yyjson_val* root = yyjson_doc_get_root(doc);
    bool found = (root != nullptr) && yyjson_is_obj(root) && (yyjson_obj_get(root, "result") != nullptr);
    yyjson_doc_free(doc);
    return found;
}

} // namespace

std::string encodePluginRequest(const PluginRequest& request)
{
    if (request.params.has_value())
        return rfl::rpc::jsonrpc::encode_request(request.id, request.method, *request.params);
    return rfl::json::write(RequestNoParamsEnvelope{
        .jsonrpc = {},
        .id = request.id.raw(),
        .method = request.method,
    });
}


StreamControl::StreamControl(const boost::asio::any_io_executor& executor) : executor_(executor) // NOLINT
{
}


void StreamControl::start(const std::string& stream_id, const ServerSettings& server_setttings, OnNotification&& notification_handler,
                          OnRequest&& request_handler, OnLog&& log_handler)
{
    notification_handler_ = std::move(notification_handler);
    request_handler_ = std::move(request_handler);
    log_handler_ = std::move(log_handler);

    doStart(stream_id, server_setttings);
}


void StreamControl::command(const PluginRequest& request, OnResponse&& response_handler)
{
    // use strand to serialize commands sent from different threads
    boost::asio::post(executor_, [this, request, response_handler = std::move(response_handler)]() mutable
    {
        if (response_handler)
            request_callbacks_[request.id] = std::move(response_handler);

        doCommand(request);
    });
}


void StreamControl::onReceive(const std::string& json_str)
{
    auto parsed = rfl::json::read<IncomingPluginFrame>(json_str);
    if (!parsed)
    {
        LOG(ERROR, LOG_TAG) << "Failed to parse message: " << parsed.error().what() << "\n";
        return;
    }

    auto& frame = *parsed;
    if (!frame.jsonrpc.has_value() || *frame.jsonrpc != "2.0")
    {
        LOG(ERROR, LOG_TAG) << "Failed to parse message: missing or invalid jsonrpc version\n";
        return;
    }

    if (frame.method.has_value() && !frame.method->empty())
    {
        if (!frame.id.has_value())
        {
            if (notification_handler_)
                notification_handler_(PluginNotification{.method = std::move(*frame.method), .params = std::move(frame.params)});
        }
        else
        {
            if (request_handler_)
                request_handler_(
                    PluginRequest{.id = rfl::rpc::RequestId::from_raw(std::move(*frame.id)), .method = std::move(*frame.method), .params = std::move(frame.params)});
        }
        return;
    }

    if (frame.id.has_value() && (frame.result.has_value() || frame.error.has_value() || hasResultKey(json_str)))
    {
        auto req_id = rfl::rpc::RequestId::from_raw(std::move(*frame.id));
        if (!frame.result.has_value() && !frame.error.has_value())
            frame.result = rfl::json::Raw{};
        PluginResponse response{
            .id = req_id,
            .result = std::move(frame.result),
            .error = std::move(frame.error),
        };
        LOG(INFO, LOG_TAG) << "Response: " << json_str << ", id: " << response.id.str() << "\n";
        // TODO: call request_callbacks_ on timeout with error
        auto iter = request_callbacks_.find(response.id);
        if (iter != request_callbacks_.end())
        {
            auto cb = std::move(iter->second);
            request_callbacks_.erase(iter);
            cb(response);
        }
        else
        {
            LOG(WARNING, LOG_TAG) << "No request found for response with id: " << response.id.str() << "\n";
        }
        return;
    }

    LOG(WARNING, LOG_TAG) << "Not handling message: " << json_str << "\n";
}


void StreamControl::onLog(std::string message)
{
    if (log_handler_)
        log_handler_(std::move(message));
}


ScriptStreamControl::ScriptStreamControl(const boost::asio::any_io_executor& executor, const std::filesystem::path& plugin_dir, std::string script,
                                         std::string params)
    : StreamControl(executor), script_(std::move(script)), params_(std::move(params))
{
    namespace fs = utils::file;
    if (!fs::exists(script_))
    {
        if (fs::exists(plugin_dir / script_))
            script_ = plugin_dir / script_;
        else
            throw SnapException("Control script not found: \"" + script_ + "\"");
    }
}


void ScriptStreamControl::doStart(const std::string& stream_id, const ServerSettings& server_setttings)
{
    pipe_stderr_ = bp::pipe();
    pipe_stdout_ = bp::pipe();
    stringstream params;
    params << " " << params_;
    params << " \"--stream=" + stream_id + "\"";
    if (server_setttings.http.enabled)
    {
        params << " --snapcast-port=" << server_setttings.http.port;
        params << " --snapcast-host=" << server_setttings.http.host;
    }
    LOG(DEBUG, LOG_TAG) << "Starting control script: '" << script_ << "', params: '" << params.str() << "'\n";
    try
    {
        process_ = bp::child(script_ + params.str(), bp::std_out > pipe_stdout_, bp::std_err > pipe_stderr_, bp::std_in < in_,
                             bp::on_exit = [](int exit, const std::error_code& ec_in)
        {
            auto severity = AixLog::Severity::debug;
            if (exit != 0)
                severity = AixLog::Severity::error;
            LOG(severity, LOG_TAG) << "Exit code: " << exit << ", message: " << ec_in.message() << "\n";
        });
    }
    catch (const std::exception& e)
    {
        throw SnapException("Failed to start control script: '" + script_ + "', exception: " + e.what());
    }

    stream_stdout_ = make_unique<boost::asio::posix::stream_descriptor>(executor_, pipe_stdout_.native_source());
    stream_stderr_ = make_unique<boost::asio::posix::stream_descriptor>(executor_, pipe_stderr_.native_source());
    stdoutReadLine();
    stderrReadLine();
}


void ScriptStreamControl::doCommand(const PluginRequest& request)
{
    std::string msg = encodePluginRequest(request) + "\n";
    LOG(INFO, LOG_TAG) << "Sending request: " << msg;
    in_.write(msg.data(), msg.size());
    in_.flush();
}


void ScriptStreamControl::stderrReadLine()
{
    const std::string delimiter = "\n";
    boost::asio::async_read_until(*stream_stderr_, streambuf_stderr_, delimiter, [this, delimiter](const std::error_code& ec, std::size_t bytes_transferred)
    {
        if (ec)
        {
            LOG(ERROR, LOG_TAG) << "Error while reading from stderr: " << ec.message() << "\n";
            return;
        }

        // Extract up to the first delimiter.
        std::string line{buffers_begin(streambuf_stderr_.data()), buffers_begin(streambuf_stderr_.data()) + bytes_transferred - delimiter.length()};
        onLog(std::move(line));

        streambuf_stderr_.consume(bytes_transferred);
        stderrReadLine();
    });
}


void ScriptStreamControl::stdoutReadLine()
{
    const std::string delimiter = "\n";
    boost::asio::async_read_until(*stream_stdout_, streambuf_stdout_, delimiter, [this, delimiter](const std::error_code& ec, std::size_t bytes_transferred)
    {
        if (ec)
        {
            LOG(ERROR, LOG_TAG) << "Error while reading from stdout: " << ec.message() << "\n";
            return;
        }

        // Extract up to the first delimiter.
        std::string line{buffers_begin(streambuf_stdout_.data()), buffers_begin(streambuf_stdout_.data()) + bytes_transferred - delimiter.length()};
        onReceive(line);

        streambuf_stdout_.consume(bytes_transferred);
        stdoutReadLine();
    });
}


// Distinguishes `"result": null` (present JSON null) from absent `"result"`,
// since std::optional<rfl::json::Raw> collapses JSON null into std::nullopt.
bool hasResultKey(const std::string& json_str)
{
    yyjson_doc* doc = yyjson_read(json_str.data(), json_str.size(), 0);
    if (!doc)
        return false;
    yyjson_val* root = yyjson_doc_get_root(doc);
    bool found = (root != nullptr) && yyjson_is_obj(root) && (yyjson_obj_get(root, "result") != nullptr);
    yyjson_doc_free(doc);
    return found;
}

} // namespace streamreader
