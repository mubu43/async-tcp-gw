# io_uring Async TCP Gateway

A high-concurrency TCP proxy/gateway built with Linux's `io_uring` async I/O interface. Forwards traffic between clients and a backend server using a single-threaded event loop with zero-copy splice support, handling 10,000+ concurrent connections with minimal syscall overhead.

---

## Table of Contents

1. [Software Architecture](#software-architecture)
2. [End-to-End Data Flow](#end-to-end-data-flow)
3. [Component Deep Dive](#component-deep-dive)
4. [Building the Project](#building-the-project)
5. [Running the Gateway](#running-the-gateway)
6. [Building From Scratch Guide](#building-from-scratch-guide)
7. [io_uring Concepts Explained](#io_uring-concepts-explained)
8. [Performance Tuning and Benchmarking](#performance-tuning-and-benchmarking)

---

## Software Architecture

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                              Gateway (Event Loop)                            │
│                                                                             │
│   Single-threaded: no locks needed for connection state.                    │
│   All I/O is asynchronous via io_uring submission/completion queues.        │
│                                                                             │
│   ┌───────────────────┐    ┌──────────────────┐    ┌──────────────────┐    │
│   │  IoUringContext    │    │  ConnectionPool   │    │  GatewayStats    │    │
│   │                    │    │                   │    │                  │    │
│   │  - SQ (submit ops)│    │  - Fixed array    │    │  - Atomic ctrs  │    │
│   │  - CQ (get results)│   │  - Free list O(1) │    │  - Per-interval  │    │
│   │  - liburing wrap   │    │  - 16K capacity   │    │    reporting     │    │
│   └────────┬───────────┘    └────────┬──────────┘    └──────────────────┘    │
│            │                          │                                      │
│            │  submit_and_wait()       │  allocate()/release()                │
│            │  process_completions()   │  get(conn_id)                        │
│            ▼                          ▼                                      │
│   ┌─────────────────────────────────────────────────────────────────────┐   │
│   │                    Completion Handler (dispatch by OpType)            │   │
│   │                                                                      │   │
│   │  ACCEPT → handle_accept()     READ_CLIENT → handle_read_client()    │   │
│   │  CONNECT → handle_connect()   WRITE_BACKEND → handle_write_backend()│   │
│   │  SPLICE_IN → handle_splice()  READ_BACKEND → handle_read_backend()  │   │
│   │  SPLICE_OUT → handle_splice() WRITE_CLIENT → handle_write_client()  │   │
│   └─────────────────────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────────────────┘
         ▲                                              │
         │ Clients connect (TCP)                        │ Connect to backend
         │                                              ▼
    ┌─────────┐                                    ┌─────────┐
    │ Clients │                                    │ Backend │
    │ (many)  │                                    │ Server  │
    └─────────┘                                    └─────────┘
```

### Design Principles

1. **Single-threaded, event-driven**: No mutexes, no context switches between threads. The io_uring CQ serializes all events naturally.
2. **Batched syscalls**: Multiple SQEs are submitted in a single `io_uring_enter()` call. CQEs are harvested in batch.
3. **Zero-copy forwarding**: When supported, `IORING_OP_SPLICE` moves data between sockets via a kernel pipe without copying to userspace.
4. **Fixed-size connection pool**: Pre-allocated array with O(1) free-list allocation. No heap allocations during steady-state operation.
5. **Backpressure**: If a backend is slow, the gateway pauses reading from the client to prevent unbounded memory growth.
6. **Multishot accept**: A single SQE serves multiple accepts (kernel 5.19+), reducing SQ pressure under connection storms.

---

## End-to-End Data Flow

### Connection Lifecycle

```
Client                    Gateway                         Backend
  │                         │                                │
  │──── TCP SYN ───────────▶│                                │
  │                         │ CQE: ACCEPT (client_fd=7)      │
  │                         │                                │
  │                         │ Allocate Connection #42         │
  │                         │ SQE: CONNECT(backend, #42)     │
  │                         │────── TCP SYN ────────────────▶│
  │                         │                                │
  │                         │ CQE: CONNECT complete          │
  │                         │ State → CONNECTED              │
  │                         │                                │
  │                         │ SQE: READ(client_fd, #42)      │
  │                         │ SQE: READ(backend_fd, #42)     │
  │                         │                                │
  │──── "GET /..." ────────▶│                                │
  │                         │ CQE: READ_CLIENT (512 bytes)   │
  │                         │ SQE: WRITE(backend_fd, 512)    │
  │                         │────── "GET /..." ─────────────▶│
  │                         │                                │
  │                         │◀────── "HTTP 200..." ──────────│
  │                         │ CQE: READ_BACKEND (2048 bytes) │
  │                         │ SQE: WRITE(client_fd, 2048)    │
  │◀──── "HTTP 200..." ────│                                │
  │                         │                                │
  │──── TCP FIN ───────────▶│                                │
  │                         │ CQE: READ_CLIENT (0 = EOF)     │
  │                         │ close_connection(#42)           │
  │                         │ SQE: CLOSE(client_fd)          │
  │                         │ close(backend_fd)              │
  │                         │ Release Connection #42          │
  │                         │                                │
```

### Data Forwarding: Regular Mode (Read + Write)

```
  Client Socket                Gateway Process              Backend Socket
       │                            │                            │
       │  ────────────────────────▶ │                            │
       │        kernel copies       │                            │
       │        to user buffer      │                            │
       │                            │                            │
       │    ┌──────────────────┐    │                            │
       │    │  client_buf[8KB] │    │                            │
       │    │  [data........]  │    │                            │
       │    └────────┬─────────┘    │                            │
       │             │ WRITE SQE    │                            │
       │             └──────────────┼────────────────────────▶   │
       │                            │     kernel copies          │
       │                            │     from user buffer       │
       │                            │                            │
```

### Data Forwarding: Splice Mode (Zero-Copy)

```
  Client Socket                Gateway Process              Backend Socket
       │                            │                            │
       │  ═══════ SPLICE_IN ═══════▶│                            │
       │        data stays in       │                            │
       │        kernel pipe buffer  │                            │
       │                            │                            │
       │    ┌──────────────────┐    │                            │
       │    │  Kernel Pipe     │    │                            │
       │    │  (64KB buffer)   │    │                            │
       │    │  [data........]  │    │                            │
       │    └────────┬─────────┘    │                            │
       │             │ SPLICE_OUT   │                            │
       │             └══════════════┼═══════════════════════▶    │
       │                            │    data moves directly     │
       │                            │    between socket buffers  │
       │                            │    NEVER enters userspace  │
       │                            │                            │

  ═══ = zero-copy path (no user-space buffer touched)
  ─── = data crosses kernel/user boundary
```

### Backpressure Flow

```
  Client (fast)             Gateway                 Backend (slow)
       │                      │                          │
       │── data ─────────────▶│                          │
       │── data ─────────────▶│──── data ──────────────▶ │ (write succeeds)
       │── data ─────────────▶│──── data ──────────────▶ │ (write queued)
       │── data ─────────────▶│                          │ (backend slow!)
       │                      │                          │
       │                      │ bytes_pending > 64KB     │
       │                      │ → PAUSE client reads     │
       │                      │                          │
       │   (TCP window fills) │                          │ (backend catches up)
       │                      │                          │
       │                      │ CQE: WRITE_BACKEND OK    │
       │                      │ bytes_pending < 64KB     │
       │                      │ → RESUME client reads    │
       │                      │                          │
       │── data ─────────────▶│──── data ──────────────▶ │
```

---

## Component Deep Dive

### `common.h` — Constants and User Data Encoding

The 64-bit `user_data` field in io_uring CQEs is used to identify which operation completed and for which connection:

```
Bits:  [63-56: OpType][55-32: reserved][31-0: connection ID]
```

This allows the completion handler to dispatch to the correct handler with O(1) lookup.

| Constant | Value | Purpose |
|----------|-------|---------|
| `RING_ENTRIES` | 4096 | SQ/CQ depth (power of 2) |
| `MAX_CONNECTIONS` | 16384 | Pre-allocated connection pool |
| `BUFFER_SIZE` | 8192 | Per-direction read buffer |
| `PIPE_SIZE` | 65536 | Kernel pipe buffer for splice |
| `BACKPRESSURE_THRESHOLD` | 65536 | Pause reads when this much pending |

### `IoUringContext` — Ring Management

Wraps `liburing` into a C++ interface:

| Method | io_uring Operation | Purpose |
|--------|-------------------|---------|
| `get_sqe()` | `io_uring_get_sqe` | Acquire an SQE slot |
| `submit()` | `io_uring_submit` | Flush SQ to kernel |
| `process_completions()` | `io_uring_for_each_cqe` | Harvest and process CQEs |
| `prep_accept()` | `io_uring_prep_accept` | Accept new TCP client |
| `prep_multishot_accept()` | `io_uring_prep_multishot_accept` | One SQE → many accepts |
| `prep_read()` | `io_uring_prep_read` | Async socket read |
| `prep_write()` | `io_uring_prep_write` | Async socket write |
| `prep_connect()` | `io_uring_prep_connect` | Async TCP connect |
| `prep_splice()` | `io_uring_prep_splice` | Zero-copy socket→socket |
| `prep_close()` | `io_uring_prep_close` | Async fd close |

**Key design decisions:**
- If `get_sqe()` returns null (ring full), it auto-submits pending and retries
- CQEs are processed in batch with `io_uring_for_each_cqe` + `io_uring_cq_advance`
- SQPOLL mode commented out (requires CAP_SYS_NICE) but documented for advanced use

### `Connection` — Per-Connection State

```
struct Connection {
    int client_fd, backend_fd;     // Socket pair
    int pipe_fds[2];               // For splice zero-copy
    ConnState state;               // UNUSED/ACCEPTING/CONNECTED/DRAINING/CLOSING
    array<uint8_t, 8KB> client_buf, backend_buf;  // Read buffers
    bool client_read_paused;       // Backpressure flag
    ...
};
```

**Key design decisions:**
- `alignas(64)`: Each connection struct is cache-line aligned to prevent false sharing
- Fixed-size buffers: No heap allocation during forwarding
- Operation flags (`client_read_pending`, etc.): Prevent double-submitting the same operation
- State machine prevents use-after-free (operations check state before acting)

### `ConnectionPool` — O(1) Allocation

```
┌─────────────────────────────────────────────────────────────┐
│  connections_[0]  [1]  [2]  [3]  [4]  ... [16383]          │
│     USED       FREE  USED  USED  FREE      FREE            │
└─────────────────────────────────────────────────────────────┘
                   │                  │         │
                   └──── free_list_ ──┴─────────┘
                         [1, 4, ..., 16383]
```

- `allocate()`: Pop from free list → O(1)
- `release()`: Push to free list → O(1)
- `get(id)`: Direct array index → O(1)

### `Gateway` — The Event Loop

The main loop is elegantly simple:

```cpp
while (running) {
    ring.process_completions([this](user_data, result, flags) {
        OpType op = decode_op_type(user_data);
        uint32_t conn_id = decode_conn_id(user_data);
        switch (op) {
            case ACCEPT:        handle_accept(result, flags); break;
            case CONNECT:       handle_connect(conn_id, result); break;
            case READ_CLIENT:   handle_read_client(conn_id, result); break;
            case WRITE_BACKEND: handle_write_backend(conn_id, result); break;
            ...
        }
    });
    ring.submit();  // Submit any new SQEs generated by handlers
}
```

**Each handler follows the pattern:**
1. Look up connection by ID
2. Check if connection is still active
3. Handle error (close connection) or success (submit next operation)
4. The submitted operation will produce a future CQE, continuing the cycle

---

## Building the Project

### Prerequisites

- Linux kernel 5.6+ (io_uring support)
- Kernel 5.19+ recommended (multishot accept)
- GCC 10+ or Clang 12+ (C++20)
- CMake 3.16+
- **liburing-dev** (the io_uring userspace library)

### Install Dependencies

```bash
# Ubuntu/Debian
sudo apt install liburing-dev cmake g++

# Fedora
sudo dnf install liburing-devel cmake gcc-c++

# From source (if package is outdated)
git clone https://github.com/axboe/liburing.git
cd liburing && ./configure && make && sudo make install
```

### Build Commands

```bash
cd project4-io-uring-gateway

mkdir -p build && cd build

# Debug build
cmake -DCMAKE_BUILD_TYPE=Debug ..
make -j$(nproc)

# Release build (for benchmarking)
cmake -DCMAKE_BUILD_TYPE=Release ..
make -j$(nproc)

# Binaries produced:
#   build/tcp_gateway    — The io_uring TCP proxy
#   build/echo_backend   — Test echo server (epoll-based)
#   build/load_test      — Multi-connection load generator
```

### Verify io_uring Support

```bash
# Check kernel version (need 5.6+)
uname -r

# Check if io_uring is available
cat /proc/kallsyms | grep io_uring_setup

# Check liburing
pkg-config --modversion liburing
```

---

## Running the Gateway

### Quick Start (3 terminals)

```bash
# Terminal 1: Start echo backend
./echo_backend -p 9090

# Terminal 2: Start gateway (proxies 8080 → 9090)
./tcp_gateway -l 0.0.0.0:8080 -b 127.0.0.1:9090

# Terminal 3: Test with curl
curl http://127.0.0.1:8080/hello
# Or: echo "hello" | nc 127.0.0.1 8080
```

### Gateway Command-Line Options

| Flag | Long | Description | Default |
|------|------|-------------|---------|
| `-l` | `--listen` | Frontend address:port | `0.0.0.0:8080` |
| `-b` | `--backend` | Backend address:port | `127.0.0.1:9090` |
| `-c` | `--cpu` | Pin to CPU core | disabled |
| `-r` | `--ring-size` | io_uring entries | `4096` |
| | `--no-splice` | Disable splice (use buffers) | splice on |
| | `--no-multishot` | Disable multishot accept | multishot on |
| `-v` | `--verbose` | Per-connection logging | off |
| `-q` | `--quiet` | Disable stats | off |

### Load Testing

```bash
# 1000 connections, 256-byte messages, 30 seconds
./load_test -c 1000 -s 256 -d 30

# 10000 connections across 4 threads
./load_test -c 2500 -T 4 -d 60

# High throughput test (large messages)
./load_test -c 100 -s 8192 -d 30
```

### Monitoring syscalls (compare with epoll)

```bash
# Count syscalls during 10 seconds
strace -c -p $(pidof tcp_gateway) &
sleep 10
kill -INT $!

# Key metric: io_uring_enter calls should be much fewer
# than read/write/epoll_wait calls in an epoll server
```

---

## Building From Scratch Guide

### Phase 1: Understand io_uring (Start Here)

**Why first:** Before writing any proxy logic, understand the fundamental submission/completion model.

**Steps:**
1. Write a minimal program that creates an io_uring instance
2. Submit a single `IORING_OP_NOP` and wait for completion
3. Submit a `IORING_OP_READ` on stdin and process the CQE
4. Understand SQE, CQE, `user_data`, submission, and completion

**Minimal example:**
```cpp
#include <liburing.h>
#include <stdio.h>

int main() {
    struct io_uring ring;
    io_uring_queue_init(32, &ring, 0);

    // Submit a NOP
    struct io_uring_sqe* sqe = io_uring_get_sqe(&ring);
    io_uring_prep_nop(sqe);
    sqe->user_data = 42;
    io_uring_submit(&ring);

    // Wait for completion
    struct io_uring_cqe* cqe;
    io_uring_wait_cqe(&ring, &cqe);
    printf("Completed: user_data=%llu, res=%d\n", cqe->user_data, cqe->res);
    io_uring_cqe_seen(&ring, cqe);

    io_uring_queue_exit(&ring);
}
```

**Concepts learned:**
- SQE (Submission Queue Entry): "I want this I/O operation done"
- CQE (Completion Queue Entry): "This I/O operation is done, here's the result"
- `user_data`: Your cookie to identify which operation completed
- `io_uring_submit()`: Flush SQEs to kernel (single syscall for many ops)

---

### Phase 2: The IoUringContext Wrapper

**Why second:** Encapsulate liburing's C API in a clean C++ class before building on top.

**Steps:**
1. Create `IoUringContext` with constructor/destructor (RAII)
2. Add `get_sqe()` with auto-submit-on-full fallback
3. Add `process_completions()` with a callback
4. Add convenience `prep_*` methods (accept, read, write, connect, close)
5. Test with a simple echo server (accept → read → write → loop)

**Test it:**
```bash
# Build a simple echo server using your wrapper
# Then: echo "hello" | nc 127.0.0.1 8080
```

**Concepts learned:**
- Ring sizing and kernel resource limits
- CQE batch processing (`io_uring_for_each_cqe` + `cq_advance`)
- SQE flags (IOSQE_IO_LINK for chaining operations)
- Error handling (negative `res` in CQE = `-errno`)

---

### Phase 3: Connection Pool

**Why third:** Need efficient connection management before building the proxy.

**Steps:**
1. Design the `Connection` struct (client_fd, backend_fd, buffers, state)
2. Implement `ConnectionPool` with fixed array + free list
3. Decide on the `user_data` encoding scheme (OpType + ConnID)
4. Test allocation/deallocation performance

**Concepts learned:**
- Pool allocators vs heap allocation (why malloc is forbidden in the hot path)
- Cache-line alignment (`alignas(64)`) for connection structs
- State machine design for connection lifecycle
- `user_data` encoding strategies (bit-packing for context)

---

### Phase 4: Basic TCP Proxy (Accept + Connect + Forward)

**Why fourth:** Connect the pieces into a working proxy without optimizations.

**Steps:**
1. Submit ACCEPT on listen socket
2. On accept completion: allocate connection, submit CONNECT to backend
3. On connect completion: submit READ on both sides
4. On read completion: submit WRITE to the other side
5. On write completion: submit READ again (loop)
6. On read returns 0 (EOF): close both sides

**This is the core proxy logic.** Once this works, you have a functional gateway.

**Test it:**
```bash
./echo_backend -p 9090 &
./tcp_gateway -l 0.0.0.0:8080 -b 127.0.0.1:9090 --no-splice &
echo "hello world" | nc 127.0.0.1 8080
# Should echo back "hello world"
```

**Concepts learned:**
- Chaining async operations (each CQE triggers the next SQE)
- Non-blocking connect via io_uring
- EOF detection (read returns 0)
- Cleanup lifecycle (close both fds, release connection)

---

### Phase 5: Backpressure

**Why fifth:** Without backpressure, a fast client overwhelms a slow backend and OOMs the gateway.

**Steps:**
1. Track `bytes_pending_to_backend` per connection
2. When pending > threshold: set `client_read_paused = true`, don't submit READ_CLIENT
3. When WRITE_BACKEND completes: decrement pending, check if we should resume
4. Same logic for backend → client direction

**Test it:**
```bash
# Create a "slow backend" that sleeps between reads
# Send data fast from client
# Verify gateway memory stays bounded
```

**Concepts learned:**
- Why backpressure is critical in proxies
- TCP flow control vs application-level flow control
- The relationship between read pausing and TCP window
- Credit-based flow control patterns

---

### Phase 6: Splice (Zero-Copy)

**Why sixth:** An optimization layer on top of the working proxy.

**Steps:**
1. Create a pipe per connection (`pipe2()`)
2. Replace READ_CLIENT + WRITE_BACKEND with:
   - `SPLICE_IN`: client_fd → pipe_write_end
   - `SPLICE_OUT`: pipe_read_end → backend_fd
3. Data never enters user space!
4. Fallback to buffer mode if pipe creation fails

**Architecture of splice forwarding:**
```
client_fd ──SPLICE_IN──▶ pipe[1] ──pipe buffer──▶ pipe[0] ──SPLICE_OUT──▶ backend_fd
                         (write end)               (read end)
```

**Concepts learned:**
- `splice()` system call and pipe buffers
- Why zero-copy matters (saves 2 memory copies per packet)
- Trade-offs: pipes consume kernel resources (file descriptors)
- When splice can't be used (need to inspect/modify data)

---

### Phase 7: Multishot Accept and Polish

**Final step:** Optimize connection acceptance and add production features.

**Steps:**
1. Replace per-accept SQE with `IORING_OP_ACCEPT` multishot
2. Handle `IORING_CQE_F_MORE` flag (multishot still active)
3. Re-arm if multishot is cancelled
4. Add statistics reporting
5. Add CPU pinning
6. Add graceful shutdown (drain connections on SIGINT)

**Concepts learned:**
- Multishot operations (one SQE → many CQEs)
- `IORING_CQE_F_MORE` flag semantics
- Production hardening (signals, stats, resource limits)

---

## io_uring Concepts Explained

### Submission Queue (SQ) and Completion Queue (CQ)

```
User Space                          Kernel Space
┌──────────────┐                    ┌──────────────┐
│     SQ       │                    │   Kernel     │
│  [SQE][SQE]  │──io_uring_enter──▶│  processes   │
│  [SQE][SQE]  │    (1 syscall     │  all SQEs    │
│              │     for N ops)    │  concurrently │
└──────────────┘                    └──────┬───────┘
                                           │
┌──────────────┐                           │
│     CQ       │◀──────────────────────────┘
│  [CQE][CQE]  │   kernel writes completions
│  [CQE][CQE]  │   (no syscall needed to read!)
└──────────────┘
```

### Why io_uring is Faster Than epoll

| Aspect | epoll | io_uring |
|--------|-------|----------|
| Notify readiness | `epoll_wait()` → `read()` (2 syscalls) | 1 CQE (0 extra syscalls) |
| Batch I/O | One `read()`/`write()` per call | N ops per `io_uring_enter()` |
| Copy overhead | `read()` copies to user buffer | splice bypasses user space |
| Accept storm | One `accept()` per syscall | Multishot: 1 SQE → N accepts |
| Memory model | Kernel → user copy | Shared ring buffer (mmap'd) |

### user_data Encoding

Every SQE has a 64-bit `user_data` field that is echoed back in the CQE:

```
┌─────────────────────────────────────────────────────────────┐
│  Bit 63-56: OpType (8 bits)  │  Bit 31-0: Connection ID    │
├──────────────────────────────┼──────────────────────────────┤
│  ACCEPT=0, READ_CLIENT=2,   │  Index into ConnectionPool   │
│  WRITE_BACKEND=3, ...        │  (0 to 16383)               │
└──────────────────────────────┴──────────────────────────────┘
```

This enables O(1) dispatch in the completion handler: decode the op type, look up the connection, call the appropriate handler.

---

## Performance Tuning and Benchmarking

### System Configuration

```bash
# 1. Increase file descriptor limit (for 10K+ connections)
ulimit -n 100000
# Or permanently in /etc/security/limits.conf:
# * soft nofile 100000
# * hard nofile 100000

# 2. Increase io_uring memory limit
# /etc/sysctl.conf:
# kernel.io_uring_disabled = 0

# 3. TCP tuning
sudo sysctl -w net.core.somaxconn=65535
sudo sysctl -w net.ipv4.tcp_max_syn_backlog=65535
sudo sysctl -w net.ipv4.tcp_tw_reuse=1

# 4. Disable TCP timestamps for lower latency
sudo sysctl -w net.ipv4.tcp_timestamps=0

# 5. CPU isolation (kernel cmdline)
# isolcpus=2,3 nohz_full=2,3
```

### Benchmarking

```bash
# Start backend and gateway
./echo_backend -p 9090 &
./tcp_gateway -l 0.0.0.0:8080 -b 127.0.0.1:9090 -c 2 &

# Basic load test
./load_test -c 1000 -d 30 -s 256

# High concurrency test (10K connections)
./load_test -c 2500 -T 4 -d 60

# Compare syscalls vs epoll
strace -c -e io_uring_enter,read,write,epoll_wait -p $(pidof tcp_gateway) &
sleep 10 && kill %1

# Profile with perf
perf record -g -p $(pidof tcp_gateway) -- sleep 10
perf report
```

### Expected Performance

| Metric | Target | How to Verify |
|--------|--------|---------------|
| Concurrent connections | 10,000+ | `load_test -c 2500 -T 4` |
| Syscalls/sec | << epoll equivalent | `strace -c` comparison |
| Throughput | 5 Gbps | `load_test -c 100 -s 8192 -T 4` |
| Latency (proxy overhead) | < 50μs | Load test avg latency metric |

### Splice vs Buffer Mode Comparison

```bash
# With splice (default)
./tcp_gateway -l 0.0.0.0:8080 -b 127.0.0.1:9090 &
./load_test -c 100 -s 8192 -d 10
# Note throughput

# Without splice
./tcp_gateway -l 0.0.0.0:8080 -b 127.0.0.1:9090 --no-splice &
./load_test -c 100 -s 8192 -d 10
# Compare throughput (splice should be higher for large messages)
```

---

## Project Structure

```
project4-io-uring-gateway/
├── CMakeLists.txt              # Build system (links liburing)
├── README.md                   # This documentation
├── include/
│   ├── common.h                # Constants, OpType enum, user_data encoding
│   ├── io_uring_context.h      # io_uring C++ wrapper interface
│   ├── connection.h            # Connection struct + pool
│   └── gateway.h               # Main event loop
├── src/
│   ├── main.cpp                # Entry point, CLI parsing, signals
│   ├── io_uring_context.cpp    # liburing wrapper implementation
│   ├── connection.cpp          # Connection pool implementation
│   └── gateway.cpp             # Event loop + all handlers
└── tools/
    ├── echo_backend.cpp        # Simple echo server for testing
    └── load_test.cpp           # Multi-connection load generator
```

---

## Comparison: epoll vs io_uring Architecture

### Traditional epoll proxy (what this replaces):

```
while (true) {
    int n = epoll_wait(epfd, events, MAX, -1);  // syscall #1
    for (int i = 0; i < n; i++) {
        if (events[i] is readable) {
            read(fd, buf, len);   // syscall #2
            write(other_fd, buf, len);  // syscall #3
        }
    }
}
// Per message: 3 syscalls minimum (epoll_wait + read + write)
```

### io_uring proxy (this project):

```
while (true) {
    ring.process_completions(handler);  // harvests CQEs (no syscall!)
    ring.submit();                      // syscall: batches ALL pending ops
}
// Per batch: 1 syscall for N operations
// With SQPOLL: 0 syscalls (kernel thread polls SQ)
```

---

## Potential Extensions

1. **SQPOLL mode**: Let a kernel thread poll the SQ, eliminating ALL syscalls in the hot path
2. **Provided buffers**: Register a buffer pool with the kernel to avoid per-read buffer management
3. **Multi-ring**: One ring per CPU core for parallel processing
4. **HTTP parsing**: Add HTTP/1.1 awareness for intelligent routing
5. **TLS termination**: Add OpenSSL integration for HTTPS → HTTP proxying
6. **Health checking**: Periodically probe backend health, route around failures
7. **Metrics endpoint**: Expose Prometheus-compatible stats via HTTP
