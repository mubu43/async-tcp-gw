cmake_minimum_required(VERSION 3.16)
project(IoUringTCPGateway VERSION 1.0.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

# Compiler flags
add_compile_options(
    -Wall -Wextra -Wpedantic
    -march=native
    -O2
)

set(CMAKE_CXX_FLAGS_RELEASE "-O3 -DNDEBUG -march=native -flto")

# --- TCP Gateway Application ---
add_executable(tcp_gateway
    src/main.cpp
    src/io_uring_context.cpp
    src/connection.cpp
    src/gateway.cpp
)

target_include_directories(tcp_gateway PRIVATE ${CMAKE_SOURCE_DIR}/include)
# liburing is required: install with `apt install liburing-dev`
target_link_libraries(tcp_gateway PRIVATE uring pthread)

# --- Echo Backend (for testing) ---
add_executable(echo_backend
    tools/echo_backend.cpp
)
target_include_directories(echo_backend PRIVATE ${CMAKE_SOURCE_DIR}/include)
target_link_libraries(echo_backend PRIVATE pthread)

# --- Load Test Client ---
add_executable(load_test
    tools/load_test.cpp
)
target_include_directories(load_test PRIVATE ${CMAKE_SOURCE_DIR}/include)
target_link_libraries(load_test PRIVATE pthread)
