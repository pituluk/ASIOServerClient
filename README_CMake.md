# Building with CMake

## Requirements

| Component | Version | Notes |
|---|---|---|
| CMake | >= 3.16 | |
| C++ compiler | C++20 | GCC 10+, Clang 10+ or MSVC 2019+ |
| ASIO | fetched | Standalone ASIO fetched from `chriskohlhoff/asio` at configure time - **no Boost installation needed** |
| OpenSSL | optional | Enabled by default (`ASIOSERVERCLIENT_ENABLE_SSL=ON`); skipped with a status message if not found |

## ASIO setup

The project uses **standalone ASIO** (no Boost.Asio). It is downloaded via
`FetchContent` from <https://github.com/chriskohlhoff/asio> and used
header-only: upstream ASIO ships **no CMake target**, so the root
`CMakeLists.txt` does not `add_subdirectory` it as a library - it only adds
`<asio_SOURCE_DIR>/include` to the target's include path. That means:

* there is no `asio::asio` target to link against; nothing else is needed,
* ASIO's own license (Boost Software License 1.0) travels with the fetched
  sources and is unaffected by this project's GPL - see LICENSE.md,
* to pin a version, change `GIT_TAG master` in `CMakeLists.txt` to a release
  tag (e.g. `asio-1-31-0`).

If you prefer to provide ASIO yourself (e.g. system package or
`FetchContent_Populate` into a fixed directory), any directory containing
`asio.hpp` on the include path works; guard the `asio_SOURCE_DIR` block
accordingly.

## Consuming with FetchContent (recommended)

```cmake
cmake_minimum_required(VERSION 3.16)
project(Example)

include(FetchContent)
FetchContent_Declare(
  ASIOServerClient
  GIT_REPOSITORY https://github.com/pituluk/ASIOServerClient.git
  GIT_TAG        v2.0.0
)
FetchContent_MakeAvailable(ASIOServerClient)

add_executable(myapp main.cpp)
target_link_libraries(myapp PRIVATE ASIOServerClient::ASIOServerClient)
```

The namespaced alias `ASIOServerClient::ASIOServerClient` is available both
for in-tree and FetchContent consumers, and the install/export rules produce
a usable `ASIOServerClientTargets.cmake` package.

## Building this repository standalone

```powershell
cmake -S . -B build
cmake --build build --config Release
```

Options:

| Option | Default | Effect |
|---|---|---|
| `BUILD_EXAMPLE` | `OFF` | Adds `Example/` (chat server + FTXUI client; the client also fetches FTXUI v5) |
| `ASIOSERVERCLIENT_ENABLE_SSL` | `ON` | Links OpenSSL and defines `ASIOSERVERCLIENT_HAVE_OPENSSL` when OpenSSL is found |

To disable SSL (plain TCP/UDP only):

```powershell
cmake -S . -B build -DASIOSERVERCLIENT_ENABLE_SSL=OFF
```

To build the example:

```powershell
cmake -S . -B build -DBUILD_EXAMPLE=ON
cmake --build build --config Release
# Example/Server  - chat server (TCP 7777 + UDP 7777)
# Example/Client  - FTXUI chat client
```

## Installing

```powershell
cmake -S . -B build -DCMAKE_INSTALL_PREFIX=C:/deps/asioserverclient
cmake --build build --target install
```

Installs headers under `include/`, the library under `lib/`, and the export
set under `lib/cmake/ASIOServerClient` for `find_package(ASIOServerClient)`.

## Troubleshooting

* **ASIO fetch fails offline** - pre-populate with
  `-DFETCHCONTENT_SOURCE_DIR_ASIO=<dir-containing-asio.hpp-parent>`, or set
  `FETCHCONTENT_FULLY_DISCONNECTED=ON` after a successful configure.
* **`OpenSSL not found`** - set `OPENSSL_ROOT_DIR` to your OpenSSL
  installation, or configure with `-DASIOSERVERCLIENT_ENABLE_SSL=OFF`.
* **Compile errors about coroutines** - ensure C++20 is enabled
  (`CMAKE_CXX_STANDARD 20` + `CMAKE_CXX_STANDARD_REQUIRED ON`, already set)
  and your compiler supports it (MSVC needs `/std:c++20`, which the target
  feature `cxx_std_20` requests).