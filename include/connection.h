#pragma once

#include "common.h"

#include <array>
#include <cstdint>
#include <cstddef>
#include <netinet/in.h>
#include <vector>

namespace gateway {

/// Connection state
enum class ConnState : uint8_t {
    UNUSED = 0,         // Slot is free
    ACCEPTING,          // Client accepted, connecting to backend
    CONNECTED,          // Both sides connected, forwarding data
    DRAINING,           // One side closed, draining remaining data
    CLOSING,            // Shutdown in progress
};

/// Represents one proxied connection (client ↔ gateway ↔ backend).
/// Uses a fixed-size buffer per direction to avoid heap allocations in the hot path.
struct alignas(64) Connection {
    // File descriptors
    int client_fd{-1};
    int backend_fd{-1};

    // Pipe for splice-based zero-copy (two ends)
    int pipe_fds[2]{-1, -1};

    // State
    ConnState state{ConnState::UNUSED};
    uint32_t id{0};

    // Buffers for read/write (used when splice is not available)
    std::array<uint8_t, BUFFER_SIZE> client_buf{};
    std::array<uint8_t, BUFFER_SIZE> backend_buf{};

    // Buffer tracking
    size_t client_buf_len{0};    // Bytes available in client_buf to write to backend
    size_t backend_buf_len{0};   // Bytes available in backend_buf to write to client

    // Backpressure / flow control
    uint32_t send_credits{INITIAL_CREDITS};   // Credits for sending to backend
    size_t bytes_pending_to_backend{0};        // Bytes queued toward backend
    size_t bytes_pending_to_client{0};         // Bytes queued toward client
    bool client_read_paused{false};            // Reading from client paused (backpressure)
    bool backend_read_paused{false};           // Reading from backend paused

    // Operation tracking (prevent double-submits)
    bool client_read_pending{false};
    bool backend_read_pending{false};
    bool client_write_pending{false};
    bool backend_write_pending{false};

    // Statistics
    uint64_t bytes_from_client{0};
    uint64_t bytes_from_backend{0};

    // Client address (for logging)
    struct sockaddr_in client_addr{};

    /// Reset to initial state (reuse slot).
    void reset();

    /// Check if this connection slot is in use.
    bool is_active() const { return state != ConnState::UNUSED; }
};

/// Connection pool manages a fixed-size array of Connection objects.
/// Provides O(1) allocation/deallocation via a free list.
class ConnectionPool {
public:
    ConnectionPool();

    /// Allocate a connection slot. Returns nullptr if pool is full.
    Connection* allocate();

    /// Release a connection slot back to the pool.
    void release(Connection* conn);

    /// Get a connection by ID.
    Connection* get(uint32_t id);

    /// Number of active connections.
    uint32_t active_count() const { return active_count_; }

    /// Total capacity.
    uint32_t capacity() const { return MAX_CONNECTIONS; }

private:
    std::array<Connection, MAX_CONNECTIONS> connections_;
    std::vector<uint32_t> free_list_;
    uint32_t active_count_{0};
};

} // namespace gateway
