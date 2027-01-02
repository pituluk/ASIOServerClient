// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) 2026 pituluk (lukasz@pitu.me) and contributors
// See LICENSE.md for the full GNU General Public License v3.0 text.
#ifndef ASIOSERVERCLIENT_THREADPOOL_HPP
#define ASIOSERVERCLIENT_THREADPOOL_HPP
#include <asio.hpp>
#include <cstddef>
#include <exception>
#include <functional>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <utility>
#include <vector>

// A small owned thread pool for asio::io_context. It owns the io_context, a
// work guard that keeps io_context::run() alive while the pool runs, and
// `threads` background threads executing the run loop. Servers no longer own
// contexts or threads; they take an asio::io_context& (typically from a
// ThreadPool), so one pool can run any number of servers:
//
//   ThreadPool pool(4);                            // context + work guard + 4 threads
//   TCPServer tcp(pool.getIoContext(), ip, port);
//   UDPServer udp(pool.getIoContext(), ip, udpPort);
//   tcp.start();                                  // schedules the first accept
//   ...
//   tcp.stop(); udp.stop();                       // per-server graceful shutdown
//   pool.stop();                                  // release work, stop, join threads
//
// Exception routing: ASIO handlers normally report failures through
// std::error_code. If a handler still throws (or an allocation fails), the
// exception escapes io_context::run() on whichever pool thread was running
// it; each pool thread catches it and forwards the std::exception_ptr to the
// sink installed with setErrorHandler(). ASIO does not tell the pool *which*
// handler threw, so per-server attribution is not possible at this level -
// that is why TCPServer/UDPServer wrap their user-callback invocations in
// try/catch and route those exceptions to the originating server's own error
// path. The pool handler is the last-resort safety net for anything else.
//
// Notes:
//  * stop() must not be called from a thread running the pool's context
//    (it joins its own worker threads).
//  * The pool does not restart io_context::run() if it exits (normally or
//    after an exception); construct a new pool/context if you need to run
//    again.
//  * Destroying the pool stops it; destroy any servers using the pool
//    before the pool.
class ThreadPool {
public:
	explicit ThreadPool(std::size_t threads = 1)
		: workGuard_(context_.get_executor()), threads_(threads) {
		// Throw rather than assert: in NDEBUG builds an assert vanishes and
		// threads == 0 would silently create a pool that never runs anything.
		if (threads == 0) {
			throw std::invalid_argument("ThreadPool: thread count must be greater than zero");
		}
		// Sanity cap to prevent accidental OOM from excessive thread counts.
		// hardware_concurrency() returns 0 if undetectable; cap at 256 as absolute max.
		const std::size_t max_threads = std::max<std::size_t>(std::thread::hardware_concurrency() * 2, 256);
		if (threads > max_threads) {
			throw std::invalid_argument("ThreadPool: thread count exceeds sanity limit (" + std::to_string(max_threads) + ")");
		}
		for (std::size_t i = 0; i < threads_; ++i) {
			workers_.emplace_back([this] { runLoop(); });
		}
		// Record worker thread IDs for runtime check in stop().
		for (auto& w : workers_) {
			workerIds_.push_back(w.get_id());
		}
	}
	~ThreadPool() { stop(); }

	// Non-copyable and non-movable: the worker threads capture `this`.
	ThreadPool(const ThreadPool&) = delete;
	ThreadPool& operator=(const ThreadPool&) = delete;
	ThreadPool(ThreadPool&&) = delete;
	ThreadPool& operator=(ThreadPool&&) = delete;

	// The context every server attached to this pool should use.
	asio::io_context& getIoContext() noexcept { return context_; }

	std::size_t threadCount() const noexcept { return threads_; }

	// Installs the sink for exceptions that escape io_context::run() (see the
	// class documentation). May be called from any thread; the handler itself
	// runs on a pool thread.
	// IMPORTANT: The error handler MUST NOT throw. If it throws, the exception
	// is caught and swallowed to prevent std::terminate (the pool has no
	// mechanism to propagate it further).
	void setErrorHandler(std::function<void(std::exception_ptr)> handler) noexcept {
		std::lock_guard<std::mutex> lock(errorGuard_);
		errorHandler_ = std::move(handler);
	}

	// Releases the work guard, stops the context and joins the worker
	// threads. Idempotent. Must not be called from a pool thread (would deadlock).
	void stop() noexcept {
		// Runtime check: calling stop() from a pool thread would deadlock
		// because we join our own worker threads.
		const std::thread::id thisId = std::this_thread::get_id();
		for (auto id : workerIds_) {
			if (id == thisId) {
				throw std::logic_error("ThreadPool::stop() called from a pool thread; this would deadlock");
			}
		}
		{
			std::lock_guard<std::mutex> lock(stopGuard_);
			if (stopped_) {
				return;
			}
			stopped_ = true;
		}
		workGuard_.reset();
		context_.stop();
		for (auto& worker : workers_) {
			if (worker.joinable()) {
				worker.join();
			}
		}
	}

private:
	void runLoop() noexcept {
		try {
			context_.run();
		}
		catch (...) {
			std::function<void(std::exception_ptr)> handler;
			{
				std::lock_guard<std::mutex> lock(errorGuard_);
				handler = errorHandler_;
			}
			if (handler) {
				handler(std::current_exception());
			}
			// Without a handler the exception is swallowed. Servers route
			// user-callback exceptions themselves; this catch only prevents
			// std::terminate from an escaping handler.
		}
	}

	asio::io_context context_;
	asio::executor_work_guard<asio::io_context::executor_type> workGuard_;
	std::vector<std::thread> workers_;
	std::vector<std::thread::id> workerIds_;
	std::size_t threads_ = 0;
	std::function<void(std::exception_ptr)> errorHandler_;
	std::mutex errorGuard_;
	std::mutex stopGuard_;
	bool stopped_ = false;
};

#endif // ASIOSERVERCLIENT_THREADPOOL_HPP