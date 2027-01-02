// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) 2026 pituluk (lukasz@pitu.me) and contributors
// See LICENSE.md for the full GNU General Public License v3.0 text.
// Third-party: standalone ASIO (fetched via CMake, Boost Software License
// 1.0) and, when enabled, OpenSSL (dual license) are NOT covered by this
// project's GPL; see the "License boundaries" section of LICENSE.md.
#ifndef ASIOSERVERCLIENT_SERVER_HPP
#define ASIOSERVERCLIENT_SERVER_HPP
#include <algorithm>
#include <array>
#include <asio.hpp>
#ifdef ASIOSERVERCLIENT_HAVE_OPENSSL
#include <asio/ssl.hpp>
#endif
#include <atomic>
#include <concepts>
#include <cstdint>
#include <deque>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <variant>
#include <vector>
enum class proxyHeaderParseStatus {
	SuccessProxy,
	FailedSignature,
	FailedVersion,
	FailedCommand,
	HealthCheck,
	FailedFamily,
	FailedProtocol,
	FailedLen
};

enum class ProtocolType { TCP = 1, UDP = 2 };
enum class FamilyType { IPv4 = 1, IPv6 = 2 };
// TODO: Implement IPv6 support in proxyHeader (currently IPv4 only).
class proxyHeader {
private:
	static constexpr std::array<unsigned char, 12> expectedSignature = { 0x0D, 0x0A, 0x0D, 0x0A, 0x00, 0x0D, 0x0A, 0x51, 0x55, 0x49, 0x54, 0x0A };
	std::vector<uint8_t> bytes;
	static constexpr std::size_t bsize = 28;
	ProtocolType protocolType;
	FamilyType familyType;
public:
	proxyHeader(ProtocolType t = ProtocolType::TCP, FamilyType f = FamilyType::IPv4) : bytes(28), protocolType(t), familyType(f) {}

	std::uint8_t protocolVersion = UINT8_MAX;
	std::uint8_t family = UINT8_MAX;
	std::uint16_t len = UINT16_MAX;
	std::uint32_t src_addr = UINT32_MAX;
	std::uint32_t dst_addr = UINT32_MAX;
	std::uint16_t src_port = UINT16_MAX;
	std::uint16_t dst_port = UINT16_MAX;

	size_t size();
	char* data();
	// Resets the header to an all-zero 28-byte buffer (size() is fixed at 28,
	// so clear() must not shrink the underlying storage - that would make a
	// subsequent read_proxy_header()/decode_header() read out of bounds).
	void clear();
	proxyHeaderParseStatus decode_header();
	static void read_proxy_header(asio::ip::tcp::socket* s, proxyHeader& header) {
		asio::read(*s, asio::buffer(header.data(), header.size()));
	}
};

class IConnection : public std::enable_shared_from_this<IConnection> {
public:
	virtual ~IConnection() = default;
	virtual void start() = 0;
	virtual void write(std::vector<std::uint8_t> data) = 0;
	virtual void disconnect() = 0;
	virtual void shutdown() = 0;
	virtual void onError(std::error_code ec, std::string_view message) {
		// onErrorCb may be null (default-constructed). If null, the error is silently ignored.
		// TCPServer sets onErrorCb to route errors to its error handlers.
		if (onErrorCb) onErrorCb(ec, message);
	}
	virtual void onData(const std::vector<std::uint8_t>& data) { return; }
protected:
	// Set by TCPServer to route errors to server's error handlers. May be null.
	std::function<void(std::error_code ec, std::string_view message)> onErrorCb;
	// Set by TCPServer to route data to server's data handlers. May be null.
	std::function<void(const std::vector<std::uint8_t>&)> onDataCb;
	// Set by TCPServer to notify of disconnect. May be null.
	std::function<void()> onDisconnectCb;
	friend class TCPServer;
};
template<typename Stream>
class BaseConnection : public IConnection {
public:
	BaseConnection(Stream stream_, asio::io_context& io_context, asio::ip::address ip_, asio::ip::address realIP_, std::size_t readBufferSize = 65535)
		: ip(ip_), realIP(realIP_), strand(io_context), read_buffer(readBufferSize), stream(std::move(stream_)) {
	}

	asio::ip::address ip;
	asio::ip::address realIP;
	asio::io_context::strand strand;
	std::atomic<bool> disconnected = false;

	virtual void start() override {
		this->do_read();
	}

	void write(std::vector<std::uint8_t> data) override {
		auto self = this->shared_from_this();
		if (this->disconnected)
			return;
		asio::post(this->strand, [this, self, data = std::move(data)]() {
			bool write_in_progress = !this->write_queue.empty();
			this->write_queue.push_back(std::move(data));
			if (!write_in_progress) {
				this->do_write();
			}
					});
	}

	void disconnect() override {
		this->disconnected = true;
		auto self = this->shared_from_this();
		asio::dispatch(this->strand, [this, self]() {
			if (!this->write_queue.empty()) return;
			if (this->lowest_layer().is_open()) {
				this->lowest_layer().cancel();
				this->lowest_layer().shutdown(asio::socket_base::shutdown_both);
				this->lowest_layer().close();
			}
			if (this->onDisconnectCb) this->onDisconnectCb();
			});
	}

	void shutdown() override {
		if (this->disconnected) return;
		this->disconnected = true;
		auto self = this->shared_from_this();
		asio::dispatch(this->strand, [this, self]() {
			if (this->lowest_layer().is_open()) {
				this->lowest_layer().shutdown(asio::socket_base::shutdown_both);
				this->lowest_layer().close();
			}
			});
	}

	template <typename Func>
	auto executeAfter(std::chrono::steady_clock::duration delay, Func&& func)
		-> std::future<std::invoke_result_t<Func>>
	{
		using ReturnT = std::invoke_result_t<Func>;

		// Returns a future that will hold either the result of `func()` or an exception.
		// NOTE: If the returned future is destroyed without calling .get()/.wait(),
		// any exception thrown by `func()` (or by the timer) is SILENTLY DISCARDED.
		// Callers MUST consume the future to observe errors.
		return asio::co_spawn(
			strand.context(),
			asio::bind_executor(strand,
				[delay, func = std::move(func)]() mutable -> asio::awaitable<ReturnT> {
					asio::steady_timer timer{ co_await asio::this_coro::executor };
					timer.expires_after(delay);

					asio::error_code ec;
					co_await timer.async_wait(asio::redirect_error(asio::use_awaitable, ec));

					if (ec)
						throw std::runtime_error(ec.message());

					co_return func();
				}),
			asio::use_future
		);
	}
protected:
	virtual void onData(const std::vector<std::uint8_t>& data) override {}

	Stream& get_stream() { return stream; }
	typename Stream::lowest_layer_type& lowest_layer() { return stream.lowest_layer(); }

private:
	std::deque<std::vector<std::uint8_t>> write_queue;
	std::vector<std::uint8_t> read_buffer;
	Stream stream;

	void do_read() {
		if (this->disconnected) return;

		auto self = this->shared_from_this();
		auto buf = asio::buffer(this->read_buffer.data(), this->read_buffer.size());

		stream.async_read_some(buf,
			asio::bind_executor(this->strand,
				[this, self](const std::error_code& ec, std::size_t length) {
					if (!ec && length > 0) {
						std::vector<std::uint8_t> data(this->read_buffer.begin(), this->read_buffer.begin() + length);
						// Call virtual onData (for derived classes) AND the callback (for server routing).
						// Wrap in try/catch: user overrides must not escape into io_context::run().
						try {
							this->onData(data);
						}
						catch (const std::exception& e) {
							if (this->onErrorCb) this->onErrorCb(std::make_error_code(std::errc::operation_not_supported), std::string("onData threw: ") + e.what());
						}
						catch (...) {
							if (this->onErrorCb) this->onErrorCb(std::make_error_code(std::errc::operation_not_supported), "onData threw (unknown exception)");
						}
						if (this->onDataCb) {
							try {
								this->onDataCb(data);
							}
							catch (const std::exception& e) {
								if (this->onErrorCb) this->onErrorCb(std::make_error_code(std::errc::operation_not_supported), std::string("onDataCb threw: ") + e.what());
							}
							catch (...) {
								if (this->onErrorCb) this->onErrorCb(std::make_error_code(std::errc::operation_not_supported), "onDataCb threw (unknown exception)");
							}
						}
						this->do_read();
					}
					else if (ec != asio::error::operation_aborted) {
						if (!this->disconnected) this->disconnect();
					}
				}));
	}

	void do_write() {
		auto self = this->shared_from_this();
		asio::async_write(stream,
			asio::buffer(this->write_queue.front()),
			asio::bind_executor(this->strand,
				[this, self](std::error_code ec, std::size_t /*length*/) {
					if (!ec) {
						this->write_queue.pop_front();
						if (!this->write_queue.empty()) {
							this->do_write();
						}
						else if (this->disconnected) {
							this->disconnect();
						}
					}
					else {
						// Wrap virtual onError in try/catch: user overrides must not escape into io_context::run().
						try {
							this->onError(ec, "Write failed");
						}
						catch (const std::exception& e) {
							if (this->onErrorCb) this->onErrorCb(std::make_error_code(std::errc::operation_not_supported), std::string("onError threw: ") + e.what());
						}
						catch (...) {
							if (this->onErrorCb) this->onErrorCb(std::make_error_code(std::errc::operation_not_supported), "onError threw (unknown exception)");
						}
						this->disconnect();
					}
				}));
	}
};

class TCPConnection : public BaseConnection<asio::ip::tcp::socket> {
public:
	using Base = BaseConnection<asio::ip::tcp::socket>;
	TCPConnection(asio::ip::tcp::socket socket_, asio::io_context& io_context, asio::ip::address ip_, asio::ip::address realIP_, std::size_t readBufferSize)
		: Base(std::move(socket_), io_context, ip_, realIP_, readBufferSize) {
	}
};

#ifdef ASIOSERVERCLIENT_HAVE_OPENSSL
class SSLConnection : public BaseConnection<asio::ssl::stream<asio::ip::tcp::socket>> {
public:
	SSLConnection(asio::ip::tcp::socket socket_, asio::io_context& io_context,
		asio::ssl::context& ssl_context, asio::ip::address ip_, asio::ip::address realIP_, std::size_t readBufferSize)
		: BaseConnection(asio::ssl::stream<asio::ip::tcp::socket>(std::move(socket_), ssl_context),
			io_context, ip_, realIP_, readBufferSize) {
	}
	//If you inherit make sure to call start of the class you inherited from.
	void start() override {
		auto self = this->shared_from_this();
		this->get_stream().async_handshake(asio::ssl::stream_base::server,
			asio::bind_executor(this->strand, [this, self](const std::error_code& ec) {
				if (!ec) {
					this->BaseConnection::start();  // proceed to do_read()
				}
				else {
					// Wrap virtual onError in try/catch: user overrides must not escape into io_context::run().
					try {
						this->onError(ec, "<SSLConnection::start> SSL Handshake failed");
					}
					catch (const std::exception& e) {
						if (this->onErrorCb) this->onErrorCb(std::make_error_code(std::errc::operation_not_supported), std::string("onError threw: ") + e.what());
					}
					catch (...) {
						if (this->onErrorCb) this->onErrorCb(std::make_error_code(std::errc::operation_not_supported), "onError threw (unknown exception)");
					}
					this->disconnect();
				}
				}));
	}

};

#endif

class ConnectionFactory {
public:
	virtual ~ConnectionFactory() = default;
	// readBufferSize: per-connection read buffer size (default 65535).
	virtual std::shared_ptr<IConnection> create(asio::ip::tcp::socket socket, asio::io_context& io_context, asio::ip::address ip, asio::ip::address realIP, std::size_t readBufferSize)
	{
		return std::make_shared<TCPConnection>(std::move(socket), io_context, ip, realIP, readBufferSize);
	};
};
#ifdef ASIOSERVERCLIENT_HAVE_OPENSSL
struct SSLInitContext
{
	// Stores certificate/key data by VALUE to avoid dangling references when
	// caller passes temporaries. The SSLConnectionFactory copies this data into
	// its asio::ssl::context during construction.
	SSLInitContext(std::vector<std::uint8_t> chain_file_, std::vector<std::uint8_t> private_key_file_, std::vector<std::vector<std::uint8_t>> ca_file_, asio::ssl::context::file_format file_format_ = asio::ssl::context::pem, asio::ssl::context::method ssl_method_ = asio::ssl::context::tlsv12_server)
		: chain_file(std::move(chain_file_)), private_key_file(std::move(private_key_file_)), ca_file(std::move(ca_file_)), ssl_method(ssl_method_), file_format(file_format_)
	{
		assert(!chain_file.empty());
		assert(!private_key_file.empty());
	}
	const asio::ssl::context::method ssl_method;
	const std::vector<std::uint8_t> chain_file;
	const std::vector<std::uint8_t> private_key_file;
	const std::vector<std::vector<std::uint8_t>> ca_file;
	const asio::ssl::context::file_format file_format;
};
class SSLConnectionFactory : public ConnectionFactory {
public:
	// Takes SSLInitContext by value (moves the certificate/key data into the factory).
	// The asio::ssl::context copies the data internally, so SSLInitContext can be
	// destroyed after construction.
	explicit SSLConnectionFactory(SSLInitContext sslData) : ssl_ctx(sslData.ssl_method)
	{
		ssl_ctx.use_certificate_chain(asio::buffer(sslData.chain_file));
		ssl_ctx.use_private_key(asio::buffer(sslData.private_key_file), sslData.file_format);
		if (!sslData.ca_file.empty()) {
			for (const auto& cert : sslData.ca_file)
			{
				if (!cert.empty()) {
					ssl_ctx.add_certificate_authority(asio::buffer(cert));
				}
			}
		}
		ssl_ctx.set_verify_mode(asio::ssl::verify_peer | asio::ssl::verify_fail_if_no_peer_cert);
	}
	virtual ~SSLConnectionFactory() = default;
	std::shared_ptr<IConnection> create(asio::ip::tcp::socket socket, asio::io_context& io_context, asio::ip::address ip, asio::ip::address realIP, std::size_t readBufferSize) override
	{
		return std::make_shared<SSLConnection>(std::move(socket), io_context, ssl_ctx, ip, realIP, readBufferSize);
	};
protected:
	asio::ssl::context ssl_ctx;
};
#endif


// Threading / lifetime model (applies to TCPServer and UDPServer alike):
//
// Neither server owns an io_context, a work guard or any threads. Both take
// an external asio::io_context& - normally one owned by a ThreadPool
// (ThreadPool.hpp), which supplies the work guard and the run-loop threads:
//
//   ThreadPool pool(4);                          // context + work guard + threads
//   TCPServer tcp(pool.getIoContext(), ip, port);
//   UDPServer udp(pool.getIoContext(), ip, udpPort);
//   tcp.start();                                 // schedules the first accept
//   ...
//   tcp.stop(); udp.stop();                      // per-server graceful shutdown
//   pool.stop();                                 // release work, stop, join threads
//
// Rules:
//  1. The io_context must be kept alive while the servers are idle - a
//     ThreadPool's work guard does this. If you run the context yourself,
//     install asio::make_work_guard(io_context); a pending accept/receive
//     alone does not keep io_context::run() from returning.
//  2. start()/stop() manage only the server's own resources (acceptor,
//     connections, socket). The servers never call run()/stop()/join() on the
//     caller's context.
//  3. Destroy the servers before stopping the context or the ThreadPool:
//     pending completion handlers capture the server's `this`. (If the
//     context is already stopped, stop() takes a non-blocking path, so
//     destruction after io_context.stop() is also safe.)
struct TCPServerConfig {
	// nullptr (default) -> plain TCP ConnectionFactory.
	std::unique_ptr<ConnectionFactory> factory;
	// Read a PROXY protocol v2 header from each accepted socket before use.
	bool useProxyProtocol = false;
	// Per-connection read buffer size (default 65535). Larger buffers reduce
	// syscall overhead for high-throughput connections; smaller buffers save
	// memory for many idle connections.
	std::size_t readBufferSize = 65535;
};

class TCPServer {
	using ConnectionPtr = std::shared_ptr<IConnection>;
	struct ServerCallbacks {
		std::vector<std::function<bool(std::error_code, std::string_view, ConnectionPtr, asio::ip::tcp::socket*)>> onError;
		std::vector<std::function<bool(ConnectionPtr)>> onConnect;
		std::vector<std::function<void(ConnectionPtr)>> onDisconnect;
	};
public:
	// Attaches to a caller-owned io_context (see the threading model above).
	// Use TCPServerConfig to select a connection factory and/or the PROXY
	// protocol, e.g. TCPServer(io, ip, port, TCPServerConfig{.useProxyProtocol = true}).
	TCPServer(asio::io_context& io_context_, const asio::ip::address& ip_, unsigned short port_, TCPServerConfig config = {});
	TCPServer(const TCPServer&) = delete;
	TCPServer& operator=(const TCPServer&) = delete;
	~TCPServer();
	// Schedules the first async_accept on the given context. Does not run the
	// context; see the threading model above.
	void start();
	// Graceful shutdown: shuts down all connections, closes the acceptor and
	// clears `running`. Never touches the caller's io_context. Idempotent.
	void stop();
	bool join(ConnectionPtr connection);
	void leave(ConnectionPtr connection);
	void addErrorHandler(std::function<bool(std::error_code, std::string_view, ConnectionPtr, asio::ip::tcp::socket*)> errorCallback);
	void addConnectHandler(std::function<bool(ConnectionPtr)> connectCallback);
	void addDisconnectHandler(std::function<void(ConnectionPtr)> disconnectCallback);

	// Read access to the io_context in use. The server does not own it, so it
	// is exposed only as a reference through this accessor, never as a public
	// member. UDPServer mirrors this.
	asio::io_context& getIoContext() { return context_; }
	// Thread-safe snapshot of the connected clients (replaces the former
	// public `connections` member / `conGuard` locking).
	std::vector<ConnectionPtr> getConnections();

	// True while the server is accepting connections (set by start(), cleared by stop()).
	bool isRunning() const { return running.load(); }

	const asio::ip::address ip;
	const unsigned short port;
	const asio::ip::tcp::endpoint endpoint;
private:
	bool onError(std::error_code ec, std::string_view message, ConnectionPtr connection = nullptr, asio::ip::tcp::socket* socket = nullptr);
	bool onConnect(ConnectionPtr connection);
	void onDisconnect(ConnectionPtr connection);
	void do_accept();
	std::unique_ptr<ConnectionFactory> connectionFactory;
	std::shared_mutex handlerGuard;
	ServerCallbacks callbacks;
	asio::io_context& context_;
	asio::io_context::strand serverStrand;
	asio::ip::tcp::acceptor acceptor;
	bool proxied = false;
	std::mutex conGuard;
	std::vector<ConnectionPtr> connections;
	std::atomic<bool> running = false;
	std::size_t readBufferSize_ = 65535;
};

// UDP


class UDPServer {
	// See the threading / lifetime model documented above TCPServer; it
	// applies identically here. A UDP "server" is connectionless and begins
	// receiving after start() is called; use stop() to shut it down.
public:
	// Attaches to a caller-owned io_context (see the threading model above).
	UDPServer(asio::io_context& io_context_, const asio::ip::address& ip_, unsigned short port_);
	UDPServer(const UDPServer&) = delete;
	UDPServer& operator=(const UDPServer&) = delete;
	~UDPServer();
	// Schedules the first async_receive on the given context. Does not run the
	// context; see the threading model above. Idempotent.
	void start();
	// Closes the socket (pending receives complete with operation_aborted and
	// are not re-armed). Never touches the caller's io_context. Idempotent.
	void stop();
	// True while the server is receiving (set by start(), cleared by stop()).
	bool isRunning() const { return running.load(); }
	// Takes ownership of the payload (by value) and is safe to call from any
	// thread: the send is posted onto the server's io_context and the buffer
	// is kept alive by the completion handler.
	void send(const asio::ip::udp::endpoint& to, std::vector<std::uint8_t> data);
	void addDataHandler(std::function<void(UDPServer&, const asio::ip::udp::endpoint&, const std::vector<std::uint8_t>&)> handler);
	// Error handler for UDP operations (send/receive errors). Mirrors TCPServer.
	void addErrorHandler(std::function<void(std::error_code, std::string_view)> handler);

	// Read access to the io_context in use; mirrors TCPServer::getIoContext().
	asio::io_context& getIoContext() { return context_; }

	const asio::ip::address ip;
	const unsigned short port;
	const asio::ip::udp::endpoint endpoint;

private:
	void start_receive();
	void onError(std::error_code ec, std::string_view message);
	std::shared_mutex handlerGuard;
	std::vector<std::function<void(UDPServer&, const asio::ip::udp::endpoint&, const std::vector<std::uint8_t>&)>> dataHandlers;
	std::vector<std::function<void(std::error_code, std::string_view)>> errorHandlers;
	std::vector<std::uint8_t> recvBuffer;
	asio::io_context& context_;
	asio::ip::udp::socket socket;
	asio::ip::udp::endpoint remoteEndpoint;
	std::atomic<bool> running = false;

	// Lifetime token for pending async operations (send/receive). Each posted
	// handler captures a weak_ptr to this token; if the server is destroyed,
	// the token is released and handlers exit early without accessing `this`.
	std::shared_ptr<std::atomic<bool>> aliveToken_;
};

#endif // ASIOSERVERCLIENT_SERVER_HPP
