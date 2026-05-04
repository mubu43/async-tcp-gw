#pragma once

#include "common.h"
#include "io_uring_context.h"
#include "connection.h"

#include <atomic>
#include <cstdint>
#include <netinet/in.h>
#include <string>

namespace gateway {

/// Configuration for the TCP gateway.
struct GatewayConfig {
    // Frontend (client-facing)
    std::string listen_address = "0.0.0.0";
    uint16_t listen_port = 8080;

    // Backend (upstream server)
    std::string backend_address = "127.0.0.1";
    uint16_t backend_port = 9090;

    // Performance tuning
    int cpu_affinity = -1;          // Pin to CPU core (-1 = no pinning)
    bool use_splice = true;         // Use splice for zero-copy forwarding
    bool use_multishot_accept = true; // Use multishot accept (kernel 5.19+)
    unsigned ring_entries = RING_ENTRIES;

    // Logging
    bool verbose = false;
    int stats_interval_sec = 5;
};

/// Statistics tracked by the gateway.
struct GatewayStats {
    std::atomic<uint64_t> connections_accepted{0};
    std::atomic<uint64_t> connections_closed{0};
    std::atomic<uint64_t> bytes_forwarded_to_backend{0};
    std::atomic<uint64_t> bytes_forwarded_to_client{0};
    std::atomic<uint64_t> backend_connect_failures{0};
    std::atomic<uint64_t> read_errors{0};
    std::atomic<uint64_t> write_errors{0};
    std::atomic<uint64_t> completions_processed{0};
    std::atomic<uint64_t> sqes_submitted{0};
};

/// The main TCP gateway using io_uring.
///
/// Architecture:
///   - Single-threaded event loop (no locks needed for connection state)
///   - All I/O is asynchronous via io_uring SQ/CQ
///   - Connections are proxied: client ↔ gateway ↔ backend
///   - Optional splice for zero-copy data forwarding
///   - Credit-based backpressure to handle slow backends
class Gateway {
public:
    explicit Gateway(const GatewayConfig& config);
    ~Gateway();

    // Non-copyable
    Gateway(const Gateway&) = delete;
    Gateway& operator=(const Gateway&) = delete;

    /// Run the gateway event loop. Blocks until stop() is called.
    void run();

    /// Signal the event loop to stop.
    void stop();

    /// Get current statistics.
    const GatewayStats& stats() const { return stats_; }

private:
    // Setup
    int create_listen_socket();
    void setup_accept();

    // Event handlers (called from CQE processing)
    void handle_accept(int32_t result, uint32_t flags);
    void handle_connect_backend(uint32_t conn_id, int32_t result);
    void handle_read_client(uint32_t conn_id, int32_t result);
    void handle_write_backend(uint32_t conn_id, int32_t result);
    void handle_read_backend(uint32_t conn_id, int32_t result);
    void handle_write_client(uint32_t conn_id, int32_t result);
    void handle_splice_in(uint32_t conn_id, int32_t result);
    void handle_splice_out(uint32_t conn_id, int32_t result);
    void handle_close(uint32_t conn_id, int32_t result);

    // Connection lifecycle
    void initiate_backend_connection(Connection* conn);
    void start_forwarding(Connection* conn);
    void submit_client_read(Connection* conn);
    void submit_backend_read(Connection* conn);
    void close_connection(Connection* conn);

    // Backpressure
    void check_backpressure(Connection* conn);
    void resume_reading(Connection* conn, bool client_side);

    // Utilities
    void pin_to_cpu(int cpu);
    void print_stats() const;

    // State
    GatewayConfig config_;
    IoUringContext ring_;
    ConnectionPool pool_;
    GatewayStats stats_;

    int listen_fd_{-1};
    struct sockaddr_in backend_addr_{};

    std::atomic<bool> running_{false};
};

} // namespace gateway
