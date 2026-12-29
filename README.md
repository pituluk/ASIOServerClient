# ASIOServerClient

A small C++20 TCP/UDP server (and TCP client) framework built on
[standalone ASIO](https://think-async.com/Asio/) - fetched at configure time,
no Boost installation required.

* `TCPServer` - asynchronous TCP acceptor with per-connection strands,
  PROXY protocol (v2) support, pluggable `ConnectionFactory` (plain TCP or
  SSL/TLS via OpenSSL), and connect/disconnect/error handlers.
* `UDPServer` - asynchronous UDP datagram server with data handlers and a
  thread-safe `send()`.
* `BaseConnection<Stream>` / `TCPConnection` / `SSLConnection` - strand-
  serialized read/write queue with an `executeAfter()` timer helper.
* `TCPClient` - strand-based TCP/SSL client that always takes a
  caller-provided `asio::io_context&`.
* `Buffer` - byte buffer/packet helper (derived from m-byte918's
  Binary-Reader-Writer).

Build instructions live in [README_CMake.md](README_CMake.md).

## Repository layout

```
CMakeLists.txt                  Library build (FetchContent for ASIO, optional OpenSSL)
include/ASIOServerClient/       Public headers: Server.hpp, Client.hpp, Buffer.hpp,
                                ThreadPool.hpp
src/ASIOServerClient/           Implementations
Example/                        Chat server/client example (FTXUI GUI), packets
LICENSE.md                      GNU GPL v3.0 (or later) + third-party boundaries
```

## Architecture overview

```
                +----------------------------------+
                |        asio::io_context          |  <- owned by ThreadPool
                |   (shared by N servers)          |     (or by the caller)
                +----------------------------------+
                   ^            ^          ^
                   |            |          |
             async_accept   async_receive_from   per-connection
                   |            |               async_read_some /
             +-----+-----+  +---+--------+      async_write
             | TCPServer |  | UDPServer  |      (BaseConnection<>,
             +-----------+  +------------+       strand-bound)
```

* **TCP path** - `TCPServer::do_accept()` accepts sockets (optionally reading
  a PROXY v2 header first), then asks the `ConnectionFactory` to build an
  `IConnection` (`TCPConnection` or `SSLConnection`). Each connection gets its
  own `asio::io_context::strand`, so reads and writes for one connection are
  serialized without locking. The accept loop runs on a dedicated
  `serverStrand`.
* **UDP path** - `UDPServer` keeps one `async_receive_from` pending and posts
  each datagram to the registered data handlers on the context. `send()`
  posts the send onto the context and keeps the payload alive through the
  completion handler, so it is safe from any thread.
* **Client** - `TCPClient` has always used the caller-owns-the-context model;
  the servers use the same model now.

## Threading and lifetime rules

Servers own **no** context, work guard or threads. They attach to an external
`asio::io_context&`, normally supplied by `ThreadPool`
(`include/ASIOServerClient/ThreadPool.hpp`), which owns the context, a work
guard that keeps `io_context::run()` alive, and the run-loop threads:

```
ThreadPool --owns--> asio::io_context + work guard + N runner threads
   |
   +-- TCPServer(io_context&, ...)   --acceptor, connections, serverStrand
   +-- UDPServer(io_context&, ...)   --socket
```

Rules:

1. The context must be kept alive while the servers are idle - the pool's
   work guard does this. If you run the context yourself, install
   `asio::make_work_guard(io_context)`; a pending accept/receive alone does
   not keep `io_context::run()` from returning.
2. `TCPServer::start()` only schedules the first accept; `stop()` (and the
   destructors) manage the server's own resources only. The servers never
   call `run()`, `stop()` or `join()` on your context, and never stop it -
   that is the pool's (or your) job.
3. Shutdown order: `server.stop()` first (while the context runs), then
   `pool.stop()` (releases the work guard, stops the context, joins the
   threads), then destroy the servers. Destroying a server *after* the
   context is stopped is also safe: `stop()` detects `context.stopped()` and
   takes a non-blocking path.
4. Exceptions: ASIO delivers errors as `std::error_code`; handlers that throw
   are caught per-server and routed to that server's error path (see below).
   Anything that still escapes `io_context::run()` is caught by the pool and
   forwarded to `ThreadPool::setErrorHandler()`.

## Running multiple servers on one `ThreadPool`

```cpp
#include <ASIOServerClient/Server.hpp>
#include <ASIOServerClient/ThreadPool.hpp>

int main() {
    ThreadPool pool(4);                          // context + work guard + 4 threads

    TCPServer tcp(pool.getIoContext(), asio::ip::make_address("0.0.0.0"), 7777,
                  TCPServerConfig{ .useProxyProtocol = true });
    tcp.addConnectHandler([](std::shared_ptr<IConnection>) { return true; });
    tcp.start();

    UDPServer udp(pool.getIoContext(), asio::ip::make_address("0.0.0.0"), 7778);
    udp.addDataHandler([](UDPServer& s, const asio::ip::udp::endpoint& from,
                          const std::vector<std::uint8_t>& data) {
        s.send(from, data);                      // echo (thread-safe)
    });

    // ... serve ...

    tcp.stop();                                  // 1. graceful server shutdown
    udp.stop();
    pool.stop();                                 // 2. release work, stop, join threads
    // 3. servers destroyed at scope end
}
```

`Example/TestServer.cpp` is a complete runnable version (chat server + UDP
echo on one pool); `Example/ServerImpl.*` shows a derived `TCPServer` with a
custom `ConnectionFactory`.

## Public API and visibility notes

Deliberate design decisions from the `TCPServer`/`UDPServer` consistency
audit and the `ThreadPool` redesign:

* **Servers never own a context.** There is exactly one constructor shape per
  server, taking `asio::io_context&` first; `ThreadPool` supplies the
  context, work guard and threads. The former self-owning constructors
  (thread-count based) are **removed** - a breaking change that makes
  ownership unambiguous.
* **Constructor options use a config struct.** `TCPServer` takes
  `TCPServerConfig{ .factory = ..., .useProxyProtocol = ... }` (both optional,
  C++20 designated initializers), so enabling the PROXY protocol no longer
  requires passing a factory or a thread count:
  `TCPServer(io, ip, port, TCPServerConfig{.useProxyProtocol = true})`.
* **The `io_context` is private in both servers**, exposed only via
  `getIoContext()`. Previously `TCPServer::context` was a *public* member
  while `UDPServer::context` was *private*; since the server never owns the
  context now, a raw public member would imply an ownership it does not have.
* **`threadPool`, `conGuard`, `connections`, `threads`, `workGuard` no longer
  exist on the servers** (threads/work guard live in `ThreadPool`). `running`,
  `ip`, `port` and `endpoint` remain public; `endpoint` is properly
  initialized. `TCPServer::getConnections()` provides a locked snapshot of the
  connection list.
* **User callbacks are exception-contained.** `onConnect`/`onDisconnect`
  handler exceptions are routed to the originating server's `onError`;
  `onError`/UDP handler exceptions go to stderr (no recursion). Handlers are
  invoked outside `handlerGuard`, so a handler may call `addXHandler()`/
  `stop()` without deadlocking.
* **`UDPServer` gained `stop()` and a `const endpoint` member** for symmetry
  with `TCPServer`. It still has no `start()` - a UDP server is
  connectionless and starts receiving on construction.
* **`UDPServer::addHandler` was renamed `addDataHandler`** to match
  `TCPServer`'s `addXHandler` naming.
* **`UDPServer::send()` takes its payload by value** (was: non-const lvalue
  reference that was moved out from under the pending buffer - undefined
  behavior). Existing call sites passing an lvalue still compile (a copy is
  made); passing a temporary or `std::move` is now preferred.
* **The protected default constructor `TCPServer::TCPServer()` was removed.**
  Derive via the public constructor instead.
* Known remaining asymmetry: `TCPServer` has error handlers
  (`addErrorHandler`), `UDPServer` reports handler exceptions to stderr only.

## License

* This project: **GNU GPL v3.0 or later** (`SPDX-License-Identifier:
  GPL-3.0-or-later`) - see [LICENSE.md](LICENSE.md). Modified/derivative
  works that you distribute must remain open source under GPL v3-compatible
  terms, with source.
* Third-party components stay under their own licenses (ASIO: Boost Software
  License 1.0; OpenSSL: dual license; FTXUI: MIT). The boundary is documented
  in LICENSE.md; source files outside the third-party code carry SPDX headers.