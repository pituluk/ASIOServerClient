// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) 2026 pituluk (lukasz@pitu.me) and contributors
// See LICENSE.md for the full GNU General Public License v3.0 text.
#include <ASIOServerClient/Server.hpp>
#include <algorithm>
#include <iostream>
#include <ranges>
// --- proxyHeader implementation 

size_t proxyHeader::size() { return bsize; }
char* proxyHeader::data() { return (char*)bytes.data(); }
void proxyHeader::clear() { bytes.assign(bsize, 0); }
proxyHeaderParseStatus proxyHeader::decode_header() {
	bool isGoodHeader = std::ranges::equal(expectedSignature.begin(), expectedSignature.end(), bytes.begin(), bytes.begin() + expectedSignature.size());
	if (!isGoodHeader) return proxyHeaderParseStatus::FailedSignature;
	protocolVersion = bytes[expectedSignature.size()];
	uint8_t version = protocolVersion >> 4;
	uint8_t command = protocolVersion & 0xF;
	if (version != 2) return proxyHeaderParseStatus::FailedVersion;
	if (command == 0) return proxyHeaderParseStatus::HealthCheck;
	else if (command != 1) return proxyHeaderParseStatus::FailedCommand;
	family = bytes[expectedSignature.size() + 1];
	uint8_t adrFamily = family >> 4;
	uint8_t protocol = family & 0xF;
	if (adrFamily != static_cast<uint8_t>(familyType)) return proxyHeaderParseStatus::FailedFamily;
	if (protocol != static_cast<uint8_t>(protocolType)) return proxyHeaderParseStatus::FailedProtocol;
	len = bytes[expectedSignature.size() + 2] << 8 | bytes[expectedSignature.size() + 3];
	src_addr = bytes[expectedSignature.size() + 4] << 24 | bytes[expectedSignature.size() + 5] << 16 |
		bytes[expectedSignature.size() + 6] << 8 | bytes[expectedSignature.size() + 7];
	dst_addr = bytes[expectedSignature.size() + 8] << 24 | bytes[expectedSignature.size() + 9] << 16 |
		bytes[expectedSignature.size() + 10] << 8 | bytes[expectedSignature.size() + 11];
	if (len == 12) {
		src_port = bytes[expectedSignature.size() + 12] << 8 | bytes[expectedSignature.size() + 13];
		dst_port = bytes[expectedSignature.size() + 14] << 8 | bytes[expectedSignature.size() + 15];
	}
	else {
		return proxyHeaderParseStatus::FailedLen;
	}
	return proxyHeaderParseStatus::SuccessProxy;
}


// Attaches to a caller-owned io_context (normally from a ThreadPool). The
// server never runs, stops or joins it and spawns no threads; see Server.hpp
// for the threading model.
TCPServer::TCPServer(asio::io_context& io_context_, const asio::ip::address& ip_, unsigned short port_, TCPServerConfig config)
	: ip(ip_), port(port_), endpoint(ip_, port_),
	  connectionFactory(config.factory ? std::move(config.factory) : std::make_unique<ConnectionFactory>()),
	  context_(io_context_), serverStrand(context_), acceptor(context_, endpoint), proxied(config.useProxyProtocol)
{
}

TCPServer::~TCPServer() {
	// If the context is still running, stop() performs the graceful shutdown
	// synchronously; if it was already stopped, stop() takes its non-blocking
	// path. Either way the caller's io_context itself is never touched.
	if (running) {
		stop();
	}
	running = false;
	running.notify_all();
}

void TCPServer::start()
{
	if (running)
	{
		return;
	}
	// The context is run by the caller (e.g. a ThreadPool); we only schedule
	// the first accept.
	do_accept();
	running = true;
}

void TCPServer::stop() {
	if (!running)
	{
		return;
	}
	{
		std::unique_lock lock(conGuard);
		for (auto connection : connections) {
			connection->shutdown();
		}
	}
	if (context_.stopped()) {
		// The io_context is no longer running (the caller already stopped it,
		// or it never ran): the blocking dispatch below would deadlock, and
		// no handler can be running concurrently, so close the acceptor
		// directly from this thread.
		std::error_code ec;
		acceptor.close(ec);
	}
	else {
		std::promise<void> shutdownDone;
		asio::dispatch(serverStrand, [this, &shutdownDone] {
			acceptor.close();
			shutdownDone.set_value();
			});
		shutdownDone.get_future().wait();
	}
	running = false;
	running.notify_all();
}

std::vector<std::shared_ptr<IConnection>> TCPServer::getConnections() {
	std::lock_guard<std::recursive_mutex> lock(conGuard);
	return connections;
}

bool TCPServer::join(ConnectionPtr connection) {
	if (onConnect(connection)) {
		std::lock_guard<std::recursive_mutex> lock(conGuard);
		connections.push_back(connection);
		return true;
	}
	else {
		return false;
	}
}

void TCPServer::leave(ConnectionPtr connection) {
	std::lock_guard<std::recursive_mutex> lock(conGuard);
	auto it = std::find(connections.begin(), connections.end(), connection);
	if (it != connections.end()) {
		connections.erase(it);
	}
}

void TCPServer::addErrorHandler(std::function<bool(std::error_code, std::string_view, ConnectionPtr, asio::ip::tcp::socket*)> errorCallback) {
	std::unique_lock lock(handlerGuard);
	callbacks.onError.push_back(errorCallback);
}

void TCPServer::addConnectHandler(std::function<bool(ConnectionPtr)> connectCallback) {
	std::unique_lock lock(handlerGuard);
	callbacks.onConnect.push_back(connectCallback);
}

void TCPServer::addDisconnectHandler(std::function<void(ConnectionPtr)> disconnectCallback) {
	std::unique_lock lock(handlerGuard);
	callbacks.onDisconnect.push_back(disconnectCallback);
}

// The dispatch helpers below copy the handler list under the lock and invoke
// the handlers outside of it, so a handler may safely call addXHandler() (or
// even stop()) without deadlocking on handlerGuard. Each invocation is also
// wrapped in try/catch: a user callback that throws is contained and routed
// to this server's error path instead of escaping into io_context::run()
// (where the ThreadPool could no longer attribute it to us).

bool TCPServer::onError(std::error_code ec, std::string_view message, ConnectionPtr connection, asio::ip::tcp::socket* socket) {
	std::vector<std::function<bool(std::error_code, std::string_view, ConnectionPtr, asio::ip::tcp::socket*)>> handlers;
	{
		std::shared_lock lock(handlerGuard);
		handlers = callbacks.onError;
	}
	bool ret = true;
	for (const auto& callback : handlers) {
		try {
			if (!callback(ec, message, connection, socket)) {
				ret = false;
			}
		}
		catch (const std::exception& e) {
			// An error handler threw; report to stderr instead of recursing
			// back into onError().
			std::cerr << "[ASIOServerClient] error handler threw: " << e.what() << '\n';
		}
		catch (...) {
			std::cerr << "[ASIOServerClient] error handler threw (unknown exception)\n";
		}
	}
	return ret;
}
bool TCPServer::onConnect(ConnectionPtr connection) {
	std::vector<std::function<bool(ConnectionPtr)>> handlers;
	{
		std::shared_lock lock(handlerGuard);
		handlers = callbacks.onConnect;
	}
	for (const auto& callback : handlers) {
		try {
			if (!callback(connection)) {
				return false;
			}
		}
		catch (const std::exception& e) {
			onError(std::make_error_code(std::errc::operation_not_supported), std::string("connect handler threw: ") + e.what(), connection);
		}
		catch (...) {
			onError(std::make_error_code(std::errc::operation_not_supported), "connect handler threw (unknown exception)", connection);
		}
	}
	return true;
}
void TCPServer::onDisconnect(ConnectionPtr connection) {
	leave(connection);
	std::vector<std::function<void(ConnectionPtr)>> handlers;
	{
		std::shared_lock lock(handlerGuard);
		handlers = callbacks.onDisconnect;
	}
	for (const auto& callback : handlers) {
		try {
			callback(connection);
		}
		catch (const std::exception& e) {
			onError(std::make_error_code(std::errc::operation_not_supported), std::string("disconnect handler threw: ") + e.what(), connection);
		}
		catch (...) {
			onError(std::make_error_code(std::errc::operation_not_supported), "disconnect handler threw (unknown exception)", connection);
		}
	}
}

void TCPServer::do_accept() {
	asio::post(serverStrand, [this] {
		acceptor.async_accept(
			[this](std::error_code ec, asio::ip::tcp::socket socket) {
				if (ec == asio::error::operation_aborted) {
					// The acceptor was closed (stop()/destructor); do not
					// re-arm, otherwise a closed acceptor would complete
					// immediately with operation_aborted in a busy loop.
					return;
				}
				if (ec) {
					onError(ec, "Accept failed", nullptr, &socket);
					do_accept();
					return;
				}
				socket.lowest_layer().set_option(asio::ip::tcp::no_delay(true));
				asio::ip::address ip = socket.remote_endpoint().address();
				asio::ip::address realIP;
				bool accepted = true;
				if (proxied) {
					proxyHeader proxyheader;
					proxyHeader::read_proxy_header(&socket, proxyheader);
					auto status = proxyheader.decode_header();
					if (status == proxyHeaderParseStatus::SuccessProxy) {
						realIP = asio::ip::make_address_v4(proxyheader.src_addr);
					}
					else {
						// Reject this client (its socket closes with `socket`
						// below) but keep accepting: do NOT return early, or
						// one bad header would kill the accept loop.
						onError(std::make_error_code(std::errc::invalid_argument), "Proxy header failed " + std::to_string(static_cast<int>(status)), nullptr, &socket);
						accepted = false;
					}
				}
				else {
					realIP = ip;
				}
				if (accepted) {
					ConnectionPtr conn = connectionFactory->create(std::move(socket), context_, ip, realIP);
					conn->onErrorCb = [this, conn](std::error_code ec, std::string_view message) {this->onError(ec, message, conn); };
					conn->onDisconnectCb = [this, conn]() {this->onDisconnect(conn); };
					bool allowed = join(conn);
					if (allowed) {
						conn->start();
					}
					else {
						onError(std::make_error_code(std::errc::permission_denied), "Connection not allowed", conn, nullptr);
						conn->shutdown();
					}
				}
				do_accept();
			});
		});
}




// Attaches to a caller-owned io_context (normally from a ThreadPool). A UDP
// server has no separate start() phase: receiving begins as soon as it is
// constructed. The server never runs, stops or joins the context.
UDPServer::UDPServer(asio::io_context& io_context_, const asio::ip::address& ip_, unsigned short port_)
	: ip(ip_), port(port_), endpoint(ip_, port_), recvBuffer(65535),
	  context_(io_context_), socket(context_, endpoint) {
	start_receive();
}
UDPServer::~UDPServer() {
	stop();
}
void UDPServer::stop() {
	if (context_.stopped()) {
		// The io_context is no longer running (the caller already stopped
		// it): no handler can fire or be running, so close directly.
		std::error_code ec;
		socket.close(ec);
	}
	else {
		// Close synchronously on the context so that, once this returns, no
		// pending receive handler can still reference us.
		std::promise<void> shutdownDone;
		asio::dispatch(context_, [this, &shutdownDone] {
			std::error_code ec;
			socket.close(ec); // completes pending receives with operation_aborted
			shutdownDone.set_value();
			});
		shutdownDone.get_future().wait();
	}
}
void UDPServer::send(const asio::ip::udp::endpoint& to, std::vector<std::uint8_t> data) {
	// Post onto the io_context so send() is safe to call from any thread.
	// The payload is heap-allocated and kept alive by the completion handler;
	// asio::buffer() references that storage, which stays valid for the whole
	// operation. (The previous implementation built a buffer over the caller's
	// vector and then moved that same vector into the handler capture,
	// dangling the buffer - undefined behavior.)
	asio::post(context_, [this, to, payload = std::make_shared<std::vector<std::uint8_t>>(std::move(data))]() {
		socket.async_send_to(asio::buffer(*payload), to, [payload](std::error_code /*ec*/, std::size_t /*bytes_sent*/) {
			// `payload` is released here, after the operation has completed.
			});
		});
}
void UDPServer::addDataHandler(std::function<void(UDPServer&, const asio::ip::udp::endpoint&, const std::vector<std::uint8_t>&)> handler)
{
	std::unique_lock lock(handlerGuard);
	dataHandlers.push_back(handler);
}
void UDPServer::start_receive() {
	socket.async_receive_from(
		asio::buffer(recvBuffer), remoteEndpoint,
		[this](std::error_code ec, std::size_t bytes_recvd) {
			if (ec == asio::error::operation_aborted) {
				// The server/socket is shutting down; do not re-arm.
				return;
			}
			if (!ec && bytes_recvd > 0) {
				std::vector<std::uint8_t> data(recvBuffer.begin(), recvBuffer.begin() + bytes_recvd);
				asio::ip::udp::endpoint endpoint = remoteEndpoint;
				// Copy the handler list under the lock, then invoke outside
				// of it; a throwing handler is contained and reported (UDP
				// has no error-callback channel, so stderr is the fallback).
				std::vector<std::function<void(UDPServer&, const asio::ip::udp::endpoint&, const std::vector<std::uint8_t>&)>> handlers;
				{
					std::shared_lock lock(handlerGuard);
					handlers = dataHandlers;
				}
				for (const auto& handler : handlers)
				{
					asio::post(context_, [this, handler, endpoint, data] {
						try {
							handler(*this, endpoint, data);
						}
						catch (const std::exception& e) {
							std::cerr << "[ASIOServerClient] UDP data handler threw: " << e.what() << '\n';
						}
						catch (...) {
							std::cerr << "[ASIOServerClient] UDP data handler threw (unknown exception)\n";
						}
						});

				}
			}
			start_receive();
		});
}
