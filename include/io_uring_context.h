#pragma once

#include "common.h"

#include <liburing.h>
#include <cstdint>
#include <functional>

namespace gateway {

/// IoUringContext wraps the liburing io_uring instance.
/// Provides a clean C++ interface over the submission/completion cycle.
///
/// Key responsibilities:
///   - Ring initialization and teardown
///   - SQE acquisition and submission
///   - CQE harvesting and processing
///   - Multishot accept support
class IoUringContext {
public:
    /// Initialize io_uring with the given queue depth.
    /// @param entries Number of SQ entries (CQ is typically 2x)
    explicit IoUringContext(unsigned entries = RING_ENTRIES);
    ~IoUringContext();

    // Non-copyable
    IoUringContext(const IoUringContext&) = delete;
    IoUringContext& operator=(const IoUringContext&) = delete;

    /// Get a submission queue entry (SQE). Returns nullptr if ring is full.
    struct io_uring_sqe* get_sqe();

    /// Submit all pending SQEs to the kernel.
    /// @return Number of SQEs submitted, or negative on error
    int submit();

    /// Submit and wait for at least one completion.
    /// @return Number of SQEs submitted, or negative on error
    int submit_and_wait();

    /// Wait for at least `count` completions.
    /// @param count Minimum completions to wait for
    /// @return 0 on success, negative on error
    int wait_completions(unsigned count = 1);

    /// Process all available completions.
    /// @param handler Called for each CQE with (user_data, result, flags)
    /// @return Number of completions processed
    unsigned process_completions(
        const std::function<void(uint64_t user_data, int32_t res, uint32_t flags)>& handler);

    /// Peek at completions without waiting.
    /// @param handler Called for each available CQE
    /// @return Number of completions processed
    unsigned peek_completions(
        const std::function<void(uint64_t user_data, int32_t res, uint32_t flags)>& handler);

    // --- Convenience SQE preparation methods ---

    /// Prepare an ACCEPT operation.
    void prep_accept(int listen_fd, struct sockaddr* addr, socklen_t* addrlen,
                     int flags, uint64_t user_data);

    /// Prepare a multishot ACCEPT (single SQE serves multiple accepts).
    void prep_multishot_accept(int listen_fd, uint64_t user_data);

    /// Prepare a READ operation.
    void prep_read(int fd, void* buf, unsigned len, uint64_t user_data);

    /// Prepare a WRITE operation.
    void prep_write(int fd, const void* buf, unsigned len, uint64_t user_data);

    /// Prepare a CONNECT operation.
    void prep_connect(int fd, const struct sockaddr* addr, socklen_t addrlen,
                      uint64_t user_data);

    /// Prepare a CLOSE operation.
    void prep_close(int fd, uint64_t user_data);

    /// Prepare a SPLICE operation (fd_in → fd_out via pipe).
    void prep_splice(int fd_in, int64_t off_in,
                     int fd_out, int64_t off_out,
                     unsigned len, unsigned flags, uint64_t user_data);

    /// Prepare a linked timeout (attaches to previous SQE).
    void prep_link_timeout(struct __kernel_timespec* ts, uint64_t user_data);

    /// Prepare a CANCEL operation for a previous submission.
    void prep_cancel(uint64_t target_user_data, uint64_t user_data);

    /// Get underlying ring (for advanced usage).
    struct io_uring* ring() { return &ring_; }

private:
    struct io_uring ring_;
    bool initialized_;
};

} // namespace gateway
