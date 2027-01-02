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
	  context_(io_context_), serverStrand(context_), acceptor(context_, endpoint), proxied(config.useProxyProtocol),
	  readBufferSize_(config.readBufferSize)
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
	// Atomic check-and-set to prevent double-start race: two threads calling
	// start() concurrently must not both schedule an accept loop.
	bool expected = false;
	if (!running.compare_exchange_strong(expected, true)) {
		return; // Already running or another thread is starting.
	}
	// The context is run by the caller (e.g. a ThreadPool); we only schedule
	// the first accept.
	do_accept();
}

void TCPServer::stop() {
	// Atomic check-and-set to prevent double-stop race: two threads calling
	// stop() concurrently must not both execute shutdown logic.
	bool expected = true;
	if (!running.compare_exchange_strong(expected, false)) {
		return; // Already stopped or another thread is stopping.
	}
	// Copy connections under lock, then release lock before calling shutdown()
	// to avoid recursive mutex requirement (shutdown -> onDisconnect -> leave).
	std::vector<ConnectionPtr> conns;
	{
		std::lock_guard<std::mutex> lock(conGuard);
		conns = connections;
	}
	for (auto connection : conns) {
		connection->shutdown();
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
	running.notify_all();
}

std::vector<std::shared_ptr<IConnection>> TCPServer::getConnections() {
	std::lock_guard<std::mutex> lock(conGuard);
	return connections;
}

bool TCPServer::join(ConnectionPtr connection) {
	if (onConnect(connection)) {
		std::lock_guard<std::mutex> lock(conGuard);
		connections.push_back(connection);
		return true;
	}
	else {
		return false;
	}
}

void TCPServer::leave(ConnectionPtr connection) {
	std::lock_guard<std::mutex> lock(conGuard);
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
	// NOTE: leave() is called BEFORE disconnect handlers. This means the
	// connection is already removed from the server's connection list when
	// handlers run. Handlers observing getConnections() will not see this
	// connection. This is intentional: the connection has already been shut
	// down and should not be considered "connected" anymore.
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
					ConnectionPtr conn;
					try {
						conn = connectionFactory->create(std::move(socket), context_, ip, realIP, readBufferSize_);
					}
					catch (const std::exception& e) {
						onError(std::make_error_code(std::errc::operation_not_supported), std::string("Connection factory threw: ") + e.what(), nullptr, nullptr);
						return; // Socket is closed via RAII; do not re-arm accept for this connection.
					}
					catch (...) {
						onError(std::make_error_code(std::errc::operation_not_supported), "Connection factory threw (unknown exception)", nullptr, nullptr);
						return;
					}
					conn->onErrorCb = [this, conn](std::error_code ec, std::string_view message) {this->onError(ec, message, conn); };
					conn->onDataCb = [this, conn](const std::vector<std::uint8_t>& data) {this->onData(conn, data); };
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
// server begins receiving after start() is called. The server never runs,
// stops or joins the context.
UDPServer::UDPServer(asio::io_context& io_context_, const asio::ip::address& ip_, unsigned short port_)
	: ip(ip_), port(port_), endpoint(ip_, port_), recvBuffer(65535),
	  context_(io_context_), socket(context_, endpoint),
	  aliveToken_(std::make_shared<std::atomic<bool>>(true)) {
	// Receiving starts in start(), not here.
}
UDPServer::~UDPServer() {
	stop();
	// Release the lifetime token so any pending handlers exit early.
	aliveToken_.reset();
}
void UDPServer::start() {
	// Atomic check-and-set to prevent double-start race.
	bool expected = false;
	if (!running.compare_exchange_strong(expected, true)) {
		return; // Already running or another thread is starting.
	}
	start_receive();
}
void UDPServer::stop() {
	// Atomic check-and-set to prevent double-stop race.
	bool expected = true;
	if (!running.compare_exchange_strong(expected, false)) {
		return; // Already stopped or another thread is stopping.
	}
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
	running.notify_all();
}
void UDPServer::send(const asio::ip::udp::endpoint& to, std::vector<std::uint8_t> data) {
	// Post onto the io_context so send() is safe to call from any thread.
	// The payload is heap-allocated and kept alive by the completion handler;
	// asio::buffer() references that storage, which stays valid for the whole
	// operation. (The previous implementation built a buffer over the caller's
	// vector and then moved that same vector into the handler capture,
	// dangling the buffer - undefined behavior.)
	// Capture a weak_ptr to the lifetime token; if the server is destroyed,
	// the handler exits early without accessing `this`.
	auto alive = std::weak_ptr<std::atomic<bool>>(aliveToken_);
	asio::post(context_, [this, to, alive, payload = std::make_shared<std::vector<std::uint8_t>>(std::move(data))]() {
		if (auto token = alive.lock(); token && token->load()) {
			socket.async_send_to(asio::buffer(*payload), to, [this, alive, payload](std::error_code ec, std::size_t /*bytes_sent*/) {
				if (auto token = alive.lock(); token && token->load()) {
					if (ec) {
						onError(ec, "UDP send failed");
					}
				}
				// `payload` is released here, after the operation has completed.
				// The `alive` weak_ptr keeps the token alive for the duration.
				});
		}
		});
}
void UDPServer::addDataHandler(std::function<void(UDPServer&, const asio::ip::udp::endpoint&, const std::vector<std::uint8_t>&)> handler)
{
	std::unique_lock lock(handlerGuard);
	dataHandlers.push_back(handler);
}
void UDPServer::addErrorHandler(std::function<void(std::error_code, std::string_view)> handler)
{
	std::unique_lock lock(handlerGuard);
	errorHandlers.push_back(handler);
}
void UDPServer::onError(std::error_code ec, std::string_view message) {
	std::vector<std::function<void(std::error_code, std::string_view)>> handlers;
	{
		std::shared_lock lock(handlerGuard);
		handlers = errorHandlers;
	}
	for (const auto& callback : handlers) {
		try {
			callback(ec, message);
		}
		catch (const std::exception& e) {
			std::cerr << "[ASIOServerClient] UDP error handler threw: " << e.what() << '\n';
		}
		catch (...) {
			std::cerr << "[ASIOServerClient] UDP error handler threw (unknown exception)\n";
		}
	}
}
void UDPServer::start_receive() {
	// Capture a weak_ptr to the lifetime token; if the server is destroyed,
	// the handler exits early without accessing `this`.
	auto alive = std::weak_ptr<std::atomic<bool>>(aliveToken_);
	socket.async_receive_from(
		asio::buffer(recvBuffer), remoteEndpoint,
		[this, alive](std::error_code ec, std::size_t bytes_recvd) {
			if (auto token = alive.lock(); !token || !token->load()) {
				return; // Server destroyed; do not re-arm.
			}
			if (ec == asio::error::operation_aborted) {
				// The server/socket is shutting down; do not re-arm.
				return;
			}
			if (ec) {
				onError(ec, "UDP receive failed");
			}
			else if (bytes_recvd > 0) {
				// Copy data into a vector for this packet.
				auto data = std::make_shared<std::vector<std::uint8_t>>(recvBuffer.begin(), recvBuffer.begin() + bytes_recvd);
				asio::ip::udp::endpoint endpoint = remoteEndpoint;
				// Copy the handler list under the lock, then invoke outside
				// of it; a throwing handler is contained and reported (UDP
				// has no error-callback channel, so stderr is the fallback).
				std::vector<std::function<void(UDPServer&, const asio::ip::udp::endpoint&, const std::vector<std::uint8_t>&)>> handlers;
				{
					std::shared_lock lock(handlerGuard);
					handlers = dataHandlers;
				}
				if (handlers.size() == 1) {
					// Single handler (99% case): move the vector directly into the handler.
					// Zero allocations beyond the initial vector, no indirection.
					auto handlerAlive = alive;
					auto handlerData = std::move(data);
					asio::post(context_, [this, handler = handlers[0], endpoint, handlerData, handlerAlive] {
						if (auto token = handlerAlive.lock(); token && token->load()) {
							try {
								handler(*this, endpoint, *handlerData);
							}
							catch (const std::exception& e) {
								std::cerr << "[ASIOServerClient] UDP data handler threw: " << e.what() << '\n';
							}
							catch (...) {
								std::cerr << "[ASIOServerClient] UDP data handler threw (unknown exception)\n";
							}
						}
						});
				}
				else {
					// Multiple handlers: share via shared_ptr<const> to avoid copies.
					auto sharedData = std::const_pointer_cast<const std::vector<std::uint8_t>>(data);
					for (const auto& handler : handlers) {
						auto handlerAlive = alive;
						asio::post(context_, [this, handler, endpoint, sharedData, handlerAlive] {
							if (auto token = handlerAlive.lock(); token && token->load()) {
								try {
									handler(*this, endpoint, *sharedData);
								}
								catch (const std::exception& e) {
									std::cerr << "[ASIOServerClient] UDP data handler threw: " << e.what() << '\n';
								}
								catch (...) {
									std::cerr << "[ASIOServerClient] UDP data handler threw (unknown exception)\n";
								}
							}
							});
					}
				}
			}
			// Only re-arm if still running (stop() clears running).
			if (running.load()) {
				start_receive();
			}
		});
}
