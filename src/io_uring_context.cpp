#include "io_uring_context.h"

#include <cerrno>
#include <cstring>
#include <stdexcept>
#include <string>

namespace gateway {

IoUringContext::IoUringContext(unsigned entries)
    : initialized_(false)
{
    struct io_uring_params params{};
    // SQPOLL: kernel thread polls the SQ, reducing submit syscalls
    // Disabled by default as it requires root or CAP_SYS_NICE
    // params.flags = IORING_SETUP_SQPOLL;
    // params.sq_thread_idle = 1000; // ms before kernel thread sleeps

    int ret = io_uring_queue_init_params(entries, &ring_, &params);
    if (ret < 0) {
        throw std::runtime_error(
            std::string("io_uring_queue_init failed: ") + strerror(-ret));
    }
    initialized_ = true;
}

IoUringContext::~IoUringContext() {
    if (initialized_) {
        io_uring_queue_exit(&ring_);
    }
}

struct io_uring_sqe* IoUringContext::get_sqe() {
    struct io_uring_sqe* sqe = io_uring_get_sqe(&ring_);
    if (!sqe) {
        // Ring is full, try submitting pending and retry
        io_uring_submit(&ring_);
        sqe = io_uring_get_sqe(&ring_);
    }
    return sqe;
}

int IoUringContext::submit() {
    return io_uring_submit(&ring_);
}

int IoUringContext::submit_and_wait() {
    return io_uring_submit_and_wait(&ring_, 1);
}

int IoUringContext::wait_completions(unsigned count) {
    struct io_uring_cqe* cqe;
    return io_uring_wait_cqe_nr(&ring_, &cqe, count);
}

unsigned IoUringContext::process_completions(
    const std::function<void(uint64_t, int32_t, uint32_t)>& handler) {

    struct io_uring_cqe* cqe;
    unsigned processed = 0;

    // Wait for at least one
    int ret = io_uring_wait_cqe(&ring_, &cqe);
    if (ret < 0) {
        return 0;
    }

    // Process all available
    unsigned head;
    io_uring_for_each_cqe(&ring_, head, cqe) {
        handler(cqe->user_data, cqe->res, cqe->flags);
        processed++;
    }
    io_uring_cq_advance(&ring_, processed);

    return processed;
}

unsigned IoUringContext::peek_completions(
    const std::function<void(uint64_t, int32_t, uint32_t)>& handler) {

    struct io_uring_cqe* cqe;
    unsigned processed = 0;

    unsigned head;
    io_uring_for_each_cqe(&ring_, head, cqe) {
        handler(cqe->user_data, cqe->res, cqe->flags);
        processed++;
    }
    io_uring_cq_advance(&ring_, processed);

    return processed;
}

void IoUringContext::prep_accept(int listen_fd, struct sockaddr* addr,
                                  socklen_t* addrlen, int flags, uint64_t user_data) {
    struct io_uring_sqe* sqe = get_sqe();
    if (!sqe) return;
    io_uring_prep_accept(sqe, listen_fd, addr, addrlen, flags);
    io_uring_sqe_set_data64(sqe, user_data);
}

void IoUringContext::prep_multishot_accept(int listen_fd, uint64_t user_data) {
    struct io_uring_sqe* sqe = get_sqe();
    if (!sqe) return;
    io_uring_prep_multishot_accept(sqe, listen_fd, nullptr, nullptr, 0);
    io_uring_sqe_set_data64(sqe, user_data);
}

void IoUringContext::prep_read(int fd, void* buf, unsigned len, uint64_t user_data) {
    struct io_uring_sqe* sqe = get_sqe();
    if (!sqe) return;
    io_uring_prep_read(sqe, fd, buf, len, 0);
    io_uring_sqe_set_data64(sqe, user_data);
}

void IoUringContext::prep_write(int fd, const void* buf, unsigned len, uint64_t user_data) {
    struct io_uring_sqe* sqe = get_sqe();
    if (!sqe) return;
    io_uring_prep_write(sqe, fd, buf, len, 0);
    io_uring_sqe_set_data64(sqe, user_data);
}

void IoUringContext::prep_connect(int fd, const struct sockaddr* addr,
                                   socklen_t addrlen, uint64_t user_data) {
    struct io_uring_sqe* sqe = get_sqe();
    if (!sqe) return;
    io_uring_prep_connect(sqe, fd, addr, addrlen);
    io_uring_sqe_set_data64(sqe, user_data);
}

void IoUringContext::prep_close(int fd, uint64_t user_data) {
    struct io_uring_sqe* sqe = get_sqe();
    if (!sqe) return;
    io_uring_prep_close(sqe, fd);
    io_uring_sqe_set_data64(sqe, user_data);
}

void IoUringContext::prep_splice(int fd_in, int64_t off_in,
                                  int fd_out, int64_t off_out,
                                  unsigned len, unsigned flags, uint64_t user_data) {
    struct io_uring_sqe* sqe = get_sqe();
    if (!sqe) return;
    io_uring_prep_splice(sqe, fd_in, off_in, fd_out, off_out, len, flags);
    io_uring_sqe_set_data64(sqe, user_data);
}

void IoUringContext::prep_link_timeout(struct __kernel_timespec* ts, uint64_t user_data) {
    struct io_uring_sqe* sqe = get_sqe();
    if (!sqe) return;
    io_uring_prep_link_timeout(sqe, ts, 0);
    io_uring_sqe_set_data64(sqe, user_data);
}

void IoUringContext::prep_cancel(uint64_t target_user_data, uint64_t user_data) {
    struct io_uring_sqe* sqe = get_sqe();
    if (!sqe) return;
    io_uring_prep_cancel64(sqe, target_user_data, 0);
    io_uring_sqe_set_data64(sqe, user_data);
}

} // namespace gateway
