#include "gateway.h"

#include <arpa/inet.h>
#include <cerrno>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <signal.h>
#include <sys/socket.h>
#include <unistd.h>

namespace gateway {

Gateway::Gateway(const GatewayConfig& config)
    : config_(config)
    , ring_(config.ring_entries)
{
    // Resolve backend address
    backend_addr_.sin_family = AF_INET;
    backend_addr_.sin_port = htons(config_.backend_port);
    if (inet_pton(AF_INET, config_.backend_address.c_str(), &backend_addr_.sin_addr) <= 0) {
        throw std::runtime_error("Invalid backend address: " + config_.backend_address);
    }

    listen_fd_ = create_listen_socket();
}

Gateway::~Gateway() {
    if (listen_fd_ >= 0) {
        close(listen_fd_);
    }
}

int Gateway::create_listen_socket() {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) {
        throw std::runtime_error(std::string("socket(): ") + strerror(errno));
    }

    // SO_REUSEADDR + SO_REUSEPORT
    int opt = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
    setsockopt(fd, SOL_SOCKET, SO_REUSEPORT, &opt, sizeof(opt));

    // TCP_NODELAY
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &TCP_NODELAY_VAL, sizeof(TCP_NODELAY_VAL));

    // Bind
    struct sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(config_.listen_port);
    if (inet_pton(AF_INET, config_.listen_address.c_str(), &addr.sin_addr) <= 0) {
        close(fd);
        throw std::runtime_error("Invalid listen address: " + config_.listen_address);
    }

    if (bind(fd, reinterpret_cast<struct sockaddr*>(&addr), sizeof(addr)) < 0) {
        close(fd);
        throw std::runtime_error(std::string("bind(): ") + strerror(errno));
    }

    if (listen(fd, LISTEN_BACKLOG) < 0) {
        close(fd);
        throw std::runtime_error(std::string("listen(): ") + strerror(errno));
    }

    return fd;
}

void Gateway::setup_accept() {
    uint64_t user_data = encode_user_data(OpType::ACCEPT, 0);

    if (config_.use_multishot_accept) {
        ring_.prep_multishot_accept(listen_fd_, user_data);
    } else {
        ring_.prep_accept(listen_fd_, nullptr, nullptr, 0, user_data);
    }
}

void Gateway::run() {
    running_.store(true, std::memory_order_relaxed);

    if (config_.cpu_affinity >= 0) {
        pin_to_cpu(config_.cpu_affinity);
    }

    std::fprintf(stderr, "[Gateway] Listening on %s:%u → Backend %s:%u\n",
                 config_.listen_address.c_str(), config_.listen_port,
                 config_.backend_address.c_str(), config_.backend_port);
    std::fprintf(stderr, "[Gateway] Ring entries: %u, splice: %s, multishot: %s\n",
                 config_.ring_entries,
                 config_.use_splice ? "yes" : "no",
                 config_.use_multishot_accept ? "yes" : "no");

    // Submit initial ACCEPT
    setup_accept();
    ring_.submit();

    auto last_stats_time = std::chrono::steady_clock::now();

    // === Main Event Loop ===
    while (running_.load(std::memory_order_relaxed)) {
        // Wait for completions and process them
        unsigned processed = ring_.process_completions(
            [this](uint64_t user_data, int32_t res, uint32_t flags) {
                OpType op = decode_op_type(user_data);
                uint32_t conn_id = decode_conn_id(user_data);

                stats_.completions_processed.fetch_add(1, std::memory_order_relaxed);

                switch (op) {
                case OpType::ACCEPT:
                    handle_accept(res, flags);
                    break;
                case OpType::CONNECT_BACKEND:
                    handle_connect_backend(conn_id, res);
                    break;
                case OpType::READ_CLIENT:
                    handle_read_client(conn_id, res);
                    break;
                case OpType::WRITE_BACKEND:
                    handle_write_backend(conn_id, res);
                    break;
                case OpType::READ_BACKEND:
                    handle_read_backend(conn_id, res);
                    break;
                case OpType::WRITE_CLIENT:
                    handle_write_client(conn_id, res);
                    break;
                case OpType::SPLICE_IN:
                    handle_splice_in(conn_id, res);
                    break;
                case OpType::SPLICE_OUT:
                    handle_splice_out(conn_id, res);
                    break;
                case OpType::CLOSE:
                    handle_close(conn_id, res);
                    break;
                case OpType::TIMEOUT:
                    // Timeout completions are informational
                    break;
                }
            });

        if (processed > 0) {
            int submitted = ring_.submit();
            if (submitted > 0) {
                stats_.sqes_submitted.fetch_add(
                    static_cast<uint64_t>(submitted), std::memory_order_relaxed);
            }
        }

        // Periodic statistics
        if (config_.stats_interval_sec > 0) {
            auto now = std::chrono::steady_clock::now();
            auto elapsed = std::chrono::duration_cast<std::chrono::seconds>(
                now - last_stats_time).count();
            if (elapsed >= config_.stats_interval_sec) {
                print_stats();
                last_stats_time = now;
            }
        }
    }

    std::fprintf(stderr, "\n[Gateway] Shutting down...\n");
    print_stats();
}

void Gateway::stop() {
    running_.store(false, std::memory_order_relaxed);
}

// --- Event Handlers ---

void Gateway::handle_accept(int32_t result, uint32_t flags) {
    if (result < 0) {
        if (result != -ECANCELED) {
            std::fprintf(stderr, "[Gateway] Accept error: %s\n", strerror(-result));
        }
        // Re-submit accept if not using multishot
        if (!config_.use_multishot_accept && running_.load(std::memory_order_relaxed)) {
            setup_accept();
        }
        return;
    }

    int client_fd = result;
    stats_.connections_accepted.fetch_add(1, std::memory_order_relaxed);

    // Set TCP_NODELAY on client
    setsockopt(client_fd, IPPROTO_TCP, TCP_NODELAY, &TCP_NODELAY_VAL, sizeof(TCP_NODELAY_VAL));

    // Allocate connection
    Connection* conn = pool_.allocate();
    if (!conn) {
        // Pool exhausted
        close(client_fd);
        if (config_.verbose) {
            std::fprintf(stderr, "[Gateway] Connection pool full, rejecting client\n");
        }
        // Re-arm single-shot accept
        if (!config_.use_multishot_accept) {
            setup_accept();
        }
        return;
    }

    conn->client_fd = client_fd;
    conn->state = ConnState::ACCEPTING;

    if (config_.verbose) {
        std::fprintf(stderr, "[Gateway] Accepted connection #%u (fd=%d), total=%u\n",
                     conn->id, client_fd, pool_.active_count());
    }

    // Connect to backend
    initiate_backend_connection(conn);

    // For single-shot accept, re-arm (multishot auto-rearms via IORING_CQE_F_MORE)
    if (!config_.use_multishot_accept) {
        setup_accept();
    }
    // For multishot: check if the flag indicates more completions coming
    if (config_.use_multishot_accept && !(flags & IORING_CQE_F_MORE)) {
        // Multishot was cancelled, re-submit
        setup_accept();
    }
}

void Gateway::initiate_backend_connection(Connection* conn) {
    // Create non-blocking socket for backend connection
    int backend_fd = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK, 0);
    if (backend_fd < 0) {
        if (config_.verbose) {
            std::fprintf(stderr, "[Gateway] Backend socket creation failed: %s\n", strerror(errno));
        }
        stats_.backend_connect_failures.fetch_add(1, std::memory_order_relaxed);
        close_connection(conn);
        return;
    }

    // TCP_NODELAY on backend
    setsockopt(backend_fd, IPPROTO_TCP, TCP_NODELAY, &TCP_NODELAY_VAL, sizeof(TCP_NODELAY_VAL));

    conn->backend_fd = backend_fd;

    // Create pipe for splice (if using splice mode)
    if (config_.use_splice) {
        if (pipe2(conn->pipe_fds, O_NONBLOCK) < 0) {
            // Fallback to non-splice mode for this connection
            conn->pipe_fds[0] = -1;
            conn->pipe_fds[1] = -1;
        } else {
            // Set pipe size for better throughput
            fcntl(conn->pipe_fds[0], F_SETPIPE_SZ, PIPE_SIZE);
        }
    }

    // Submit async CONNECT to backend
    uint64_t user_data = encode_user_data(OpType::CONNECT_BACKEND, conn->id);
    ring_.prep_connect(backend_fd,
                       reinterpret_cast<const struct sockaddr*>(&backend_addr_),
                       sizeof(backend_addr_), user_data);
}

void Gateway::handle_connect_backend(uint32_t conn_id, int32_t result) {
    Connection* conn = pool_.get(conn_id);
    if (!conn || !conn->is_active()) return;

    if (result < 0) {
        if (config_.verbose) {
            std::fprintf(stderr, "[Gateway] Backend connect failed for #%u: %s\n",
                         conn_id, strerror(-result));
        }
        stats_.backend_connect_failures.fetch_add(1, std::memory_order_relaxed);
        close_connection(conn);
        return;
    }

    // Both sides connected — start forwarding
    conn->state = ConnState::CONNECTED;
    start_forwarding(conn);
}

void Gateway::start_forwarding(Connection* conn) {
    // Start reading from both sides
    submit_client_read(conn);
    submit_backend_read(conn);
}

void Gateway::submit_client_read(Connection* conn) {
    if (conn->client_read_pending || conn->client_read_paused) return;
    if (conn->state != ConnState::CONNECTED) return;

    if (config_.use_splice && conn->pipe_fds[1] >= 0) {
        // Splice from client socket → pipe write end
        uint64_t user_data = encode_user_data(OpType::SPLICE_IN, conn->id);
        ring_.prep_splice(conn->client_fd, -1,
                          conn->pipe_fds[1], -1,
                          BUFFER_SIZE, SPLICE_F_MOVE | SPLICE_F_NONBLOCK,
                          user_data);
    } else {
        // Regular read into buffer
        uint64_t user_data = encode_user_data(OpType::READ_CLIENT, conn->id);
        ring_.prep_read(conn->client_fd, conn->client_buf.data(),
                        BUFFER_SIZE, user_data);
    }
    conn->client_read_pending = true;
}

void Gateway::submit_backend_read(Connection* conn) {
    if (conn->backend_read_pending || conn->backend_read_paused) return;
    if (conn->state != ConnState::CONNECTED) return;

    // Always use buffer-based read for backend → client direction
    // (splice requires a separate pipe per direction)
    uint64_t user_data = encode_user_data(OpType::READ_BACKEND, conn->id);
    ring_.prep_read(conn->backend_fd, conn->backend_buf.data(),
                    BUFFER_SIZE, user_data);
    conn->backend_read_pending = true;
}

void Gateway::handle_read_client(uint32_t conn_id, int32_t result) {
    Connection* conn = pool_.get(conn_id);
    if (!conn || !conn->is_active()) return;

    conn->client_read_pending = false;

    if (result <= 0) {
        if (result == 0) {
            // Client closed connection (EOF)
            if (config_.verbose) {
                std::fprintf(stderr, "[Gateway] Client #%u disconnected\n", conn_id);
            }
        } else if (result != -ECANCELED) {
            stats_.read_errors.fetch_add(1, std::memory_order_relaxed);
        }
        close_connection(conn);
        return;
    }

    // Data received from client — forward to backend
    conn->client_buf_len = static_cast<size_t>(result);
    conn->bytes_from_client += static_cast<uint64_t>(result);
    conn->bytes_pending_to_backend += static_cast<size_t>(result);

    // Submit write to backend
    uint64_t user_data = encode_user_data(OpType::WRITE_BACKEND, conn->id);
    ring_.prep_write(conn->backend_fd, conn->client_buf.data(),
                     static_cast<unsigned>(result), user_data);
    conn->backend_write_pending = true;

    stats_.bytes_forwarded_to_backend.fetch_add(
        static_cast<uint64_t>(result), std::memory_order_relaxed);

    // Backpressure check
    check_backpressure(conn);
}

void Gateway::handle_write_backend(uint32_t conn_id, int32_t result) {
    Connection* conn = pool_.get(conn_id);
    if (!conn || !conn->is_active()) return;

    conn->backend_write_pending = false;

    if (result < 0) {
        if (result != -ECANCELED) {
            stats_.write_errors.fetch_add(1, std::memory_order_relaxed);
            if (config_.verbose) {
                std::fprintf(stderr, "[Gateway] Write to backend #%u failed: %s\n",
                             conn_id, strerror(-result));
            }
        }
        close_connection(conn);
        return;
    }

    conn->bytes_pending_to_backend -= static_cast<size_t>(result);
    conn->client_buf_len = 0;

    // Resume reading from client if we were paused
    if (conn->client_read_paused &&
        conn->bytes_pending_to_backend < BACKPRESSURE_THRESHOLD) {
        conn->client_read_paused = false;
    }

    // Continue reading from client
    submit_client_read(conn);
}

void Gateway::handle_read_backend(uint32_t conn_id, int32_t result) {
    Connection* conn = pool_.get(conn_id);
    if (!conn || !conn->is_active()) return;

    conn->backend_read_pending = false;

    if (result <= 0) {
        if (result == 0) {
            if (config_.verbose) {
                std::fprintf(stderr, "[Gateway] Backend #%u disconnected\n", conn_id);
            }
        } else if (result != -ECANCELED) {
            stats_.read_errors.fetch_add(1, std::memory_order_relaxed);
        }
        close_connection(conn);
        return;
    }

    // Data received from backend — forward to client
    conn->backend_buf_len = static_cast<size_t>(result);
    conn->bytes_from_backend += static_cast<uint64_t>(result);
    conn->bytes_pending_to_client += static_cast<size_t>(result);

    // Submit write to client
    uint64_t user_data = encode_user_data(OpType::WRITE_CLIENT, conn->id);
    ring_.prep_write(conn->client_fd, conn->backend_buf.data(),
                     static_cast<unsigned>(result), user_data);
    conn->client_write_pending = true;

    stats_.bytes_forwarded_to_client.fetch_add(
        static_cast<uint64_t>(result), std::memory_order_relaxed);
}

void Gateway::handle_write_client(uint32_t conn_id, int32_t result) {
    Connection* conn = pool_.get(conn_id);
    if (!conn || !conn->is_active()) return;

    conn->client_write_pending = false;

    if (result < 0) {
        if (result != -ECANCELED) {
            stats_.write_errors.fetch_add(1, std::memory_order_relaxed);
        }
        close_connection(conn);
        return;
    }

    conn->bytes_pending_to_client -= static_cast<size_t>(result);
    conn->backend_buf_len = 0;

    // Resume reading from backend if paused
    if (conn->backend_read_paused &&
        conn->bytes_pending_to_client < BACKPRESSURE_THRESHOLD) {
        conn->backend_read_paused = false;
    }

    // Continue reading from backend
    submit_backend_read(conn);
}

void Gateway::handle_splice_in(uint32_t conn_id, int32_t result) {
    Connection* conn = pool_.get(conn_id);
    if (!conn || !conn->is_active()) return;

    conn->client_read_pending = false;

    if (result <= 0) {
        if (result == 0) {
            if (config_.verbose) {
                std::fprintf(stderr, "[Gateway] Client #%u disconnected (splice)\n", conn_id);
            }
        } else if (result != -ECANCELED && result != -EAGAIN) {
            stats_.read_errors.fetch_add(1, std::memory_order_relaxed);
        }
        close_connection(conn);
        return;
    }

    conn->bytes_from_client += static_cast<uint64_t>(result);

    // Now splice from pipe read end → backend socket
    uint64_t user_data = encode_user_data(OpType::SPLICE_OUT, conn->id);
    ring_.prep_splice(conn->pipe_fds[0], -1,
                      conn->backend_fd, -1,
                      static_cast<unsigned>(result),
                      SPLICE_F_MOVE | SPLICE_F_NONBLOCK,
                      user_data);

    stats_.bytes_forwarded_to_backend.fetch_add(
        static_cast<uint64_t>(result), std::memory_order_relaxed);
}

void Gateway::handle_splice_out(uint32_t conn_id, int32_t result) {
    Connection* conn = pool_.get(conn_id);
    if (!conn || !conn->is_active()) return;

    if (result < 0) {
        if (result != -ECANCELED && result != -EAGAIN) {
            stats_.write_errors.fetch_add(1, std::memory_order_relaxed);
        }
        close_connection(conn);
        return;
    }

    // Continue: read more from client via splice
    submit_client_read(conn);
}

void Gateway::handle_close(uint32_t conn_id, int32_t /*result*/) {
    Connection* conn = pool_.get(conn_id);
    if (!conn) return;

    stats_.connections_closed.fetch_add(1, std::memory_order_relaxed);

    if (config_.verbose) {
        std::fprintf(stderr, "[Gateway] Connection #%u closed (client: %lu B, backend: %lu B)\n",
                     conn_id, conn->bytes_from_client, conn->bytes_from_backend);
    }

    pool_.release(conn);
}

void Gateway::close_connection(Connection* conn) {
    if (conn->state == ConnState::CLOSING || conn->state == ConnState::UNUSED) {
        return;
    }

    conn->state = ConnState::CLOSING;

    // Close client fd
    if (conn->client_fd >= 0) {
        uint64_t user_data = encode_user_data(OpType::CLOSE, conn->id);
        ring_.prep_close(conn->client_fd, user_data);
        conn->client_fd = -1;
    }

    // Close backend fd
    if (conn->backend_fd >= 0) {
        close(conn->backend_fd);
        conn->backend_fd = -1;
    }

    // Close pipe
    if (conn->pipe_fds[0] >= 0) {
        close(conn->pipe_fds[0]);
        conn->pipe_fds[0] = -1;
    }
    if (conn->pipe_fds[1] >= 0) {
        close(conn->pipe_fds[1]);
        conn->pipe_fds[1] = -1;
    }
}

void Gateway::check_backpressure(Connection* conn) {
    // If too much data pending toward backend, pause reading from client
    if (conn->bytes_pending_to_backend >= BACKPRESSURE_THRESHOLD) {
        conn->client_read_paused = true;
    }
    // If too much data pending toward client, pause reading from backend
    if (conn->bytes_pending_to_client >= BACKPRESSURE_THRESHOLD) {
        conn->backend_read_paused = true;
    }
}

void Gateway::resume_reading(Connection* conn, bool client_side) {
    if (client_side) {
        conn->client_read_paused = false;
        submit_client_read(conn);
    } else {
        conn->backend_read_paused = false;
        submit_backend_read(conn);
    }
}

void Gateway::pin_to_cpu(int cpu) {
    cpu_set_t cpuset;
    CPU_ZERO(&cpuset);
    CPU_SET(cpu, &cpuset);

    int rc = pthread_setaffinity_np(pthread_self(), sizeof(cpu_set_t), &cpuset);
    if (rc != 0) {
        std::fprintf(stderr, "[Gateway] Warning: Failed to pin to CPU %d: %s\n",
                     cpu, strerror(rc));
    } else {
        std::fprintf(stderr, "[Gateway] Pinned to CPU %d\n", cpu);
    }
}

void Gateway::print_stats() const {
    std::fprintf(stderr,
        "[Gateway] Connections: %u active | Accepted: %lu | Closed: %lu | "
        "Forwarded: %.2f MB↑ %.2f MB↓ | CQEs: %lu | Errors: r=%lu w=%lu\n",
        pool_.active_count(),
        stats_.connections_accepted.load(std::memory_order_relaxed),
        stats_.connections_closed.load(std::memory_order_relaxed),
        stats_.bytes_forwarded_to_backend.load(std::memory_order_relaxed) / (1024.0 * 1024.0),
        stats_.bytes_forwarded_to_client.load(std::memory_order_relaxed) / (1024.0 * 1024.0),
        stats_.completions_processed.load(std::memory_order_relaxed),
        stats_.read_errors.load(std::memory_order_relaxed),
        stats_.write_errors.load(std::memory_order_relaxed));
}

} // namespace gateway
