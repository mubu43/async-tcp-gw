#pragma once

#include <cstddef>
#include <cstdint>

namespace gateway {

// Ring sizes
constexpr unsigned RING_ENTRIES = 4096;         // SQ/CQ depth
constexpr unsigned MAX_CONNECTIONS = 16384;     // Max concurrent proxy connections

// Buffer management
constexpr size_t BUFFER_SIZE = 8192;            // Per-connection read buffer
constexpr size_t PIPE_SIZE = 65536;             // Pipe buffer for splice

// Networking
constexpr int LISTEN_BACKLOG = 4096;            // accept() backlog
constexpr int TCP_NODELAY_VAL = 1;             // Disable Nagle's

// Backpressure / flow control
constexpr uint32_t INITIAL_CREDITS = 8;         // Initial send credits per connection
constexpr uint32_t MAX_CREDITS = 32;            // Maximum credits
constexpr size_t BACKPRESSURE_THRESHOLD = 65536; // Bytes pending before pausing reads

// Operation types encoded in io_uring user_data
enum class OpType : uint8_t {
    ACCEPT = 0,
    CONNECT_BACKEND,
    READ_CLIENT,
    WRITE_BACKEND,
    READ_BACKEND,
    WRITE_CLIENT,
    SPLICE_IN,          // Client socket → pipe
    SPLICE_OUT,         // Pipe → backend socket
    CLOSE,
    TIMEOUT,
};

/// Encodes operation type and connection ID into io_uring user_data (64-bit).
/// Layout: [OpType: 8 bits][Reserved: 24 bits][ConnID: 32 bits]
inline uint64_t encode_user_data(OpType op, uint32_t conn_id) {
    return (static_cast<uint64_t>(op) << 56) | static_cast<uint64_t>(conn_id);
}

inline OpType decode_op_type(uint64_t user_data) {
    return static_cast<OpType>(user_data >> 56);
}

inline uint32_t decode_conn_id(uint64_t user_data) {
    return static_cast<uint32_t>(user_data & 0xFFFFFFFF);
}

} // namespace gateway
