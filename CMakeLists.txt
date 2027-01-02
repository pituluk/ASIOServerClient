# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 pituluk (lukasz@pitu.me) and contributors
# See LICENSE.md for the full GNU General Public License v3.0 text.
#
# Build notes:
#  * ASIO is fetched standalone from chriskohlhoff/asio (Boost Software
#    License 1.0). Upstream ASIO ships no CMake target, so only its include
#    directory is consumed here - see README_CMake.md.
#  * OpenSSL is optional (ASIOSERVERCLIENT_ENABLE_SSL); when found it links
#    OpenSSL::SSL/OpenSSL::Crypto and defines ASIOSERVERCLIENT_HAVE_OPENSSL.

cmake_minimum_required(VERSION 3.16)
project(ASIOServerClient VERSION 3.0.0 LANGUAGES CXX)

option(BUILD_EXAMPLE "Build example client" OFF)
option(ASIOSERVERCLIENT_ENABLE_SSL "Enable SSL support" ON)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_POSITION_INDEPENDENT_CODE ON)

include(FetchContent)
# Pinned to ASIO 1.28.1 (released 2024-01-12). Update GIT_TAG when upgrading.
# ASIO is header-only; upstream ships no CMake target, so we consume its include directory.
FetchContent_Declare(
  asio
  GIT_REPOSITORY https://github.com/chriskohlhoff/asio.git
  GIT_TAG        asio-1-28-1
)
FetchContent_MakeAvailable(asio)

file(GLOB ASIOSERVER_SOURCES CONFIGURE_DEPENDS
  "${CMAKE_CURRENT_LIST_DIR}/src/ASIOServerClient/*.cpp"
)

add_library(ASIOServerClient ${ASIOSERVER_SOURCES})

set_target_properties(ASIOServerClient PROPERTIES
  VERSION ${PROJECT_VERSION}
  SOVERSION ${PROJECT_VERSION_MAJOR}
)

# Provide a namespaced alias so FetchContent consumers can link using
# `ASIOServerClient::ASIOServerClient`.
add_library(ASIOServerClient::ASIOServerClient ALIAS ASIOServerClient)

target_compile_features(ASIOServerClient PUBLIC cxx_std_20)

target_include_directories(ASIOServerClient PUBLIC
  $<BUILD_INTERFACE:${CMAKE_CURRENT_LIST_DIR}/include>
  $<INSTALL_INTERFACE:include>
)

if(DEFINED asio_SOURCE_DIR)
  target_include_directories(ASIOServerClient PUBLIC
    $<BUILD_INTERFACE:${asio_SOURCE_DIR}/include>
    $<INSTALL_INTERFACE:include/asio>
  )
endif()

if(ASIOSERVERCLIENT_ENABLE_SSL)
  find_package(OpenSSL QUIET)
  if(OpenSSL_FOUND)
    target_link_libraries(ASIOServerClient PUBLIC OpenSSL::SSL OpenSSL::Crypto)
    target_compile_definitions(ASIOServerClient PUBLIC ASIOSERVERCLIENT_HAVE_OPENSSL=1)
  else()
    message(STATUS "OpenSSL not found. If you want OpenSSL support set OPENSSL_ROOT_DIR to your OpenSSL installation and re-run CMake.")
  endif()
endif()

install(TARGETS ASIOServerClient EXPORT ASIOServerClientTargets
  ARCHIVE DESTINATION lib
  LIBRARY DESTINATION lib
  RUNTIME DESTINATION bin
  INCLUDES DESTINATION include
)
install(EXPORT ASIOServerClientTargets FILE ASIOServerClientTargets.cmake NAMESPACE ASIOServerClient:: DESTINATION lib/cmake/ASIOServerClient)

# Install public headers
install(DIRECTORY ${CMAKE_CURRENT_LIST_DIR}/include/ DESTINATION include)

if(BUILD_EXAMPLE AND EXISTS "${CMAKE_CURRENT_LIST_DIR}/Example/CMakeLists.txt")
  add_subdirectory(Example)
endif()
