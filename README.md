# ASIOServerClient

A small C++20 TCP/UDP server (and TCP client) framework built on
[standalone ASIO](https://think-async.com/Asio/) — fetched at configure time,
no Boost installation required.

* `TCPServer` — asynchronous TCP acceptor with per-connection strands,
  PROXY protocol (v2) support, pluggable `ConnectionFactory` (plain TCP or
  SSL/TLS via OpenSSL), and connect/disconnect/error handlers.
* `UDPServer` — asynchronous UDP datagram server with data handlers and a
  thread-safe `send()`.
* `BaseConnection<Stream>` / `TCPConnection` / `SSLConnection` — strand-
  serialized read/write queue with an `executeAfter()` timer helper.
* `TCPClient` — strand-based TCP/SSL client that always takes a
  caller-provided `asio::io_context&`.
* `Buffer` — byte buffer/packet helper (derived from m-byte918's
  Binary-Reader-Writer).

Build instructions live in [README_CMake.md](README_CMake.md).

## Repository layout

```
CMakeLists.txt                  Library build (FetchContent for ASIO, optional OpenSSL)
include/ASIOServerClient/       Public headers: Server.hpp, Client.hpp, Buffer.hpp
src/ASIOServerClient/           Implementations
Example/                        Chat server/client example (FTXUI GUI), packets
LICENSE.md                      GNU GPL v3.0 (or later) + third-party boundaries
```

## Architecture overview

```
                +----------------------------------+
                |        asio::io_context          |  <- owned by the server
                |   (or shared by N servers)       |     (self-owning mode), or
                +----------------------------------+     owned by the caller
                   ^            ^          ^             (shared mode)
                   |            |          |
             async_accept   async_receive_from   per-connection
                   |            |               async_read_some /
             +-----+-----+  +---+--------+      async_write
             | TCPServer |  | UDPServer  |      (BaseConnection<>,
             +-----------+  +------------+       strand-bound)
```

* **TCP path** — `TCPServer::do_accept()` accepts sockets (optionally reading
  a PROXY v2 header first), then asks the `ConnectionFactory` to build an
  `IConnection` (`TCPConnection` or `SSLConnection`). Each connection gets its
  own `asio::io_context::strand`, so reads and writes for one connection are
  serialized without locking. The accept loop runs on a dedicated
  `serverStrand`.
* **UDP path** — `UDPServer` keeps one `async_receive_from` pending and posts
  each datagram to the registered data handlers on the context. `send()`
  posts the send onto the context and keeps the payload alive through the
  completion handler, so it is safe from any thread.
* **Client** — `TCPClient` has always used the caller-owns-the-context model;
  the servers' new shared mode mirrors it.

## Threading and lifetime rules

Both servers support two modes with strictly separated ownership:

| | Self-owning mode | Shared mode |
|---|---|---|
| Constructor | `TCPServer(ip, port[, factory, threads, useProxy])` / `UDPServer(ip, port[, threads])` | `TCPServer(io_context&, ip, port[, factory, useProxy])` / `UDPServer(io_context&, ip, port)` |
| `asio::io_context` | Created by the server | Provided by the caller |
| Threads | Spawned by `start()` (TCP) / constructor (UDP) | None — the caller runs the context |
| Work guard | Engaged (keeps `run()` alive) | None installed (caller's `run()` can return) |
| `stop()` / destructor | Stops the context, joins the threads | Never touches the caller's context |

**Shared-mode shutdown contract** (read this before sharing a context):

1. The caller must call `io_context.run()` on at least one thread.
2. Graceful shutdown: call `server.stop()` **while the context is running**,
   then `io_context.stop()`, let `run()` return / join the threads, and only
   then destroy the servers. Pending completion handlers capture `this`, so a
   server must not be destroyed while its context is live.
3. The servers never call `run()`, `stop()` or `join()` on a caller-owned
   context — that is exclusively the caller's responsibility.
4. Edge case: calling `stop()` on a context that was never run would block
   forever (the graceful path dispatches and waits). If you never run the
   context, call `io_context.stop()` first — `stop()` then takes a
   non-blocking path.

## Running multiple servers on one `asio::io_context`

```cpp
#include <ASIOServerClient/Server.hpp>

int main() {
    asio::io_context io_context;                 // one context, shared below

    TCPServer tcp(io_context, asio::ip::make_address("0.0.0.0"), 7777);
    tcp.addConnectHandler([](std::shared_ptr<IConnection>) { return true; });
    tcp.start();                                 // no threads spawned in shared mode

    UDPServer udp(io_context, asio::ip::make_address("0.0.0.0"), 7778);
    udp.addDataHandler([](UDPServer& s, const asio::ip::udp::endpoint& from,
                          const std::vector<std::uint8_t>& data) {
        s.send(from, data);                      // echo (thread-safe)
    });

    std::vector<std::thread> pool;
    for (int i = 0; i < 2; ++i)
        pool.emplace_back([&io_context] { io_context.run(); });

    // ... serve ...

    tcp.stop();                                  // 1. graceful server shutdown
    udp.stop();                                  //    (context still running)
    io_context.stop();                           // 2. stop the shared context
    for (auto& t : pool) t.join();               // 3. let run() return
    // 4. now (and only now) destroy the servers
}
```

`Example/ServerImpl.*` shows a derived `TCPServer` with a custom
`ConnectionFactory`; it can be switched to shared mode by forwarding an
`asio::io_context&` to the new `TCPServer` constructor.

## Public API and visibility notes

Deliberate design decisions from the `TCPServer`/`UDPServer` consistency
audit:

* **The `io_context` is now private in both servers, with a public read
  accessor.** Previously `TCPServer::context` was a *public* member while
  `UDPServer::context` was *private* — an inconsistency that became a
  correctness problem with shared mode, where the context may not belong to
  the server at all. Exposing the raw member would imply an ownership the
  server does not have. Both classes now expose:
  * `asio::io_context& getIoContext()` — the context in use (owned or borrowed).
  * `std::vector<std::shared_ptr<IConnection>> TCPServer::getConnections()` —
    thread-safe snapshot replacing the former public `connections` member and
    manual `conGuard` locking.
* **`threadPool`, `conGuard`, `connections`, `threads` are private** on both
  servers (implementation detail of self-owning mode; they do not exist in
  shared mode). `running`, `ip`, `port` and `endpoint` remain public;
  `endpoint` is now actually initialized (it used to be left
  default-constructed).
* **`UDPServer` gained `stop()` and a `const endpoint` member** for symmetry
  with `TCPServer`. It still has no `start()` — a UDP server is
  connectionless and starts receiving on construction.
* **`UDPServer::addHandler` was renamed `addDataHandler`** to match
  `TCPServer`'s `addXHandler` naming.
* **`UDPServer::send()` takes its payload by value** (was: non-const lvalue
  reference that was moved out from under the pending buffer — undefined
  behavior). Existing call sites passing an lvalue still compile (a copy is
  made); passing a temporary or `std::move` is now preferred.
* **The protected default constructor `TCPServer::TCPServer()` was removed**
  (it cannot coexist with the reference member introduced for shared mode).
  Derive via one of the public constructors instead.
* Known remaining asymmetry: `TCPServer` has error handlers
  (`addErrorHandler`), `UDPServer` does not yet report receive/send errors.

## License

* This project: **GNU GPL v3.0 or later** (`SPDX-License-Identifier:
  GPL-3.0-or-later`) — see [LICENSE.md](LICENSE.md). Modified/derivative
  works that you distribute must remain open source under GPL v3-compatible
  terms, with source.
* Third-party components stay under their own licenses (ASIO: Boost Software
  License 1.0; OpenSSL: dual license; FTXUI: MIT). The boundary is documented
  in LICENSE.md; source files outside the third-party code carry SPDX headers.