cmake_minimum_required(VERSION 3.25...3.31 FATAL_ERROR)

set_property(GLOBAL PROPERTY GLOBAL_DEPENDS_NO_CYCLES TRUE)

set(CMAKE_PROJECT_VERSION_MAJOR 1)
set(CMAKE_PROJECT_VERSION_MINOR 0)
set(CMAKE_PROJECT_VERSION_PATCH 0)
set(CMAKE_PROJECT_VERSION "${CMAKE_PROJECT_VERSION_MAJOR}.${CMAKE_PROJECT_VERSION_MINOR}.${CMAKE_PROJECT_VERSION_PATCH}")
PROJECT(otterbrix VERSION "${CMAKE_PROJECT_VERSION}" LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED YES)
set(CMAKE_CXX_EXTENSIONS OFF)

# Coroutines support for GCC (Clang enables coroutines by default in C++20)
if(CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
    add_compile_options(-fcoroutines)
endif()

# Sized deallocation for Clang (GCC enables it by default since C++14)
if(CMAKE_CXX_COMPILER_ID MATCHES "Clang")
    add_compile_options(-fsized-deallocation)
endif()

message (STATUS "CMAKE_BUILD_TYPE = ${CMAKE_BUILD_TYPE}")
message (STATUS "CXX_STANDARD = ${CMAKE_CXX_STANDARD}")
message(STATUS "ARCH : ${CMAKE_SYSTEM_NAME}")

#set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -DBOOST_ASIO_HAS_MOVE -DEXCEPTIONS_DISABLE=OFF " CACHE STRING "compile flags" FORCE)

option(DEV_MODE "developer mode" OFF)
option(ENABLE_ASAN "address sanitizer" OFF)
option(ENABLE_TSAN "thread sanitizer" OFF)
option(ENABLE_UBSAN "undefined behavior sanitizer" OFF)
option(EXAMPLE "Example" OFF)
option(ALLOW_BENCHMARK "Allow benchmark" OFF)
option(BUILD_PYTHON "Build Python bindings" OFF)
option(ENABLE_TRACY "Enable Tracy frame profiler (zero overhead when OFF)" OFF)
option(CONAN_EXPERIMENTAL_INCLUDE "CONAN EXPERIMENT INCLUDE" ON)

set(CMAKE_POSITION_INDEPENDENT_CODE ON)
add_definitions(-D_GNU_SOURCE)

if (DEV_MODE)
    message("DEV_MOD ON")
    add_definitions(-DDEV_MODE)
    enable_testing()

    # delete old temporary files
    set(OTTERBRIX_TEMP_DIR "/tmp")
    foreach (temp_var TEMPDIR TEMP TMP TMPDIR)
        if (DEFINED ENV{${temp_var}} AND NOT "$ENV{${temp_var}}" STREQUAL "")
            set(OTTERBRIX_TEMP_DIR "$ENV{${temp_var}}")
        endif ()
    endforeach ()
    file(REMOVE_RECURSE "${OTTERBRIX_TEMP_DIR}/otterbrix_catalog_templates")
endif()

if (ALLOW_BENCHMARK)
    set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -fno-omit-frame-pointer")
endif()

if(${CMAKE_SYSTEM_NAME} MATCHES "Darwin")

elseif(${CMAKE_SYSTEM_NAME} MATCHES "Emscripten")

elseif(NOT CMAKE_CXX_COMPILER_ID MATCHES "Clang")
    # stack track
    # unused by clang and generates an error with [-Werror,-Wunused-command-line-argument]
    set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -rdynamic")
endif()

# We do not use -Werror flag with sanitizers for the following reasons:
# 1) Sanitizers force us to build absl locally, which does contains warnings
# 2) A sanitizer teaches the compiler new complaints the code cannot answer: under
#    -fsanitize=thread gcc rejects every std::atomic_thread_fence it cannot model (-Wtsan),
#    and its std::string bounds analysis at -O0 reports impossible memcpy overlaps (-Wrestrict).
set(USE_Werror "$<NOT:$<OR:$<BOOL:${ENABLE_ASAN}>,$<BOOL:${ENABLE_TSAN}>,$<BOOL:${ENABLE_UBSAN}>>>")

if ((CMAKE_CXX_COMPILER_ID MATCHES "GNU") OR (CMAKE_CXX_COMPILER_ID MATCHES "Clang"))
    add_compile_options(

            $<${USE_Werror}:-Werror>

            -Wall
            -Wextra
            -Wpedantic

            -Wcast-align
            -Wcast-qual
            -Wconversion
            -Wctor-dtor-privacy
            -Wenum-compare
            -Wfloat-equal
            -Wnon-virtual-dtor
            -Wold-style-cast
            -Woverloaded-virtual
            -Wredundant-decls
            -Wsign-conversion
            -Wsign-promo
    )
elseif (CMAKE_CXX_COMPILER_ID MATCHES "MSVC")
    add_compile_options(/W4 /WX)
endif ()

# configuration
#############################################################################################
#clang tools

list(APPEND CMAKE_MODULE_PATH "${CMAKE_CURRENT_LIST_DIR}/cmake")

if (ENABLE_ASAN)
    set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -g -fno-omit-frame-pointer -fsanitize=address")
    set(CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -fsanitize=address")
endif()

if (ENABLE_TSAN)
    set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -g -fno-omit-frame-pointer -fsanitize=thread")
    set(CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -fsanitize=thread")
    add_compile_definitions(OTTERBRIX_TSAN_ENABLED)
endif()

if (ENABLE_UBSAN)
    set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -g -fno-omit-frame-pointer -fsanitize=undefined -fno-sanitize-recover=undefined")
    set(CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -fsanitize=undefined")
endif()


#clang tools
#############################################################################################
# conan
message(STATUS "DCMAKE_TOOLCHAIN_FILE = ${CMAKE_TOOLCHAIN_FILE}")

find_package(Boost 1.88.0 REQUIRED)
find_package(fmt 11.1.3 REQUIRED)
find_package(spdlog 1.15.1 REQUIRED)
find_package(Catch2 3 REQUIRED)
find_package(benchmark 1.6.1 REQUIRED)
find_package(actor-zeta 2.0.1 REQUIRED)

if(ENABLE_TRACY)
    # Zones live in headers and in every component, so the client is linked into each target defined below.
    find_package(Tracy REQUIRED)
    add_compile_definitions(TRACY_ENABLE)
    link_libraries(Tracy::TracyClient)
endif()

if(BUILD_PYTHON)
    set(PYBIND11_FINDPYTHON ON)
    find_package(Python3 REQUIRED COMPONENTS Interpreter Development.Module)
    find_package(pybind11 CONFIG REQUIRED)
endif()

find_package(absl CONFIG REQUIRED)
find_package(re2 CONFIG REQUIRED)


# conan
#############################################################################################
# ccache

find_program(CCACHE_FOUND ccache)
if(CCACHE_FOUND)
    message(STATUS "Using ccache: ${CCACHE_FOUND}")
    set_property(GLOBAL PROPERTY RULE_LAUNCH_COMPILE ${CCACHE_FOUND})
    set_property(GLOBAL PROPERTY RULE_LAUNCH_LINK ${CCACHE_FOUND})
    set(ENV{CCACHE_COMMENTS} "1")
endif(CCACHE_FOUND)

# ccache
#############################################################################################
#set(CMAKE_BUILD_WITH_INSTALL_RPATH ON)
#set( CMAKE_SKIP_RPATH ON)
set(CMAKE_SKIP_BUILD_RPATH FALSE)

# when building, don't use the install RPATH already
# (but later on when installing)
set(CMAKE_BUILD_WITH_INSTALL_RPATH FALSE)

#set(CMAKE_INSTALL_RPATH "${CMAKE_INSTALL_PREFIX}/lib")

# add the automatically determined parts of the RPATH
# which point to directories outside the build tree to the install RPATH
set(CMAKE_INSTALL_RPATH_USE_LINK_PATH TRUE)


include_directories(components)
add_subdirectory(core)
add_subdirectory(components)

include_directories(services)
add_subdirectory(services)
add_subdirectory(integration)
if(EXAMPLE)
    add_subdirectory(example)
endif()

if(ALLOW_BENCHMARK)
    add_subdirectory(benchmark)
    add_subdirectory(JSONBench/otterbrix)
endif()



#set(CPACK_GENERATOR "DEB")
#set(CPACK_SET_DESTDIR true)
#set(CPACK_PROJECT_CONFIG_FILE "${CMAKE_MODULE_PATH}/CPackOptions.cmake" )
#set(CPACK_DEB_COMPONENT_INSTALL ON)
#set(CPACK_DEBIAN_PACKAGE_SHLIBDEPS ON)#
#set(CPACK_DEBIAN_PACKAGE_ARCHITECTURE "amd64")
#set(CPACK_DEBIAN_PACKAGE_DESCRIPTION "")
#set(CPACK_DEBIAN_PACKAGE_MAINTAINER "")


#include (CPack)
