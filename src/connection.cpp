#include "connection.h"

#include <unistd.h>

namespace gateway {

void Connection::reset() {
    if (client_fd >= 0) {
        close(client_fd);
        client_fd = -1;
    }
    if (backend_fd >= 0) {
        close(backend_fd);
        backend_fd = -1;
    }
    if (pipe_fds[0] >= 0) {
        close(pipe_fds[0]);
        pipe_fds[0] = -1;
    }
    if (pipe_fds[1] >= 0) {
        close(pipe_fds[1]);
        pipe_fds[1] = -1;
    }

    state = ConnState::UNUSED;
    client_buf_len = 0;
    backend_buf_len = 0;
    send_credits = INITIAL_CREDITS;
    bytes_pending_to_backend = 0;
    bytes_pending_to_client = 0;
    client_read_paused = false;
    backend_read_paused = false;
    client_read_pending = false;
    backend_read_pending = false;
    client_write_pending = false;
    backend_write_pending = false;
    bytes_from_client = 0;
    bytes_from_backend = 0;
    client_addr = {};
}

ConnectionPool::ConnectionPool() {
    // Initialize free list (all slots available)
    free_list_.reserve(MAX_CONNECTIONS);
    for (uint32_t i = 0; i < MAX_CONNECTIONS; i++) {
        connections_[i].id = i;
        free_list_.push_back(i);
    }
}

Connection* ConnectionPool::allocate() {
    if (free_list_.empty()) {
        return nullptr;
    }

    uint32_t id = free_list_.back();
    free_list_.pop_back();

    Connection* conn = &connections_[id];
    conn->state = ConnState::ACCEPTING;
    active_count_++;
    return conn;
}

void ConnectionPool::release(Connection* conn) {
    if (!conn || conn->state == ConnState::UNUSED) {
        return;
    }

    uint32_t id = conn->id;
    conn->reset();
    free_list_.push_back(id);
    active_count_--;
}

Connection* ConnectionPool::get(uint32_t id) {
    if (id >= MAX_CONNECTIONS) {
        return nullptr;
    }
    return &connections_[id];
}

} // namespace gateway
