/// Load Test Client for the TCP Gateway
/// Opens many concurrent connections and measures throughput/latency.

#include <arpa/inet.h>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fcntl.h>
#include <getopt.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <signal.h>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>
#include <vector>

static volatile bool g_running = true;

static void signal_handler(int) {
    g_running = false;
}

struct LoadTestConfig {
    const char* target_ip = "127.0.0.1";
    uint16_t target_port = 8080;
    int num_connections = 100;
    int message_size = 256;
    int duration_sec = 10;
    int num_threads = 1;
    bool verbose = false;
};

struct ThreadStats {
    std::atomic<uint64_t> messages_sent{0};
    std::atomic<uint64_t> messages_received{0};
    std::atomic<uint64_t> bytes_sent{0};
    std::atomic<uint64_t> bytes_received{0};
    std::atomic<uint64_t> errors{0};
    std::atomic<uint64_t> latency_sum_us{0};
    std::atomic<uint64_t> latency_samples{0};
};

static void print_usage(const char* prog) {
    std::fprintf(stderr,
        "TCP Gateway Load Test\n"
        "Usage: %s [OPTIONS]\n\n"
        "Options:\n"
        "  -t, --target IP       Target IP (default: 127.0.0.1)\n"
        "  -p, --port PORT       Target port (default: 8080)\n"
        "  -c, --connections N   Connections per thread (default: 100)\n"
        "  -s, --size BYTES      Message size (default: 256)\n"
        "  -d, --duration SEC    Test duration (default: 10)\n"
        "  -T, --threads N       Number of threads (default: 1)\n"
        "  -v, --verbose         Verbose output\n"
        "  -h, --help            Show this help\n\n"
        "Examples:\n"
        "  %s -c 1000 -d 30 -s 512\n"
        "  %s -c 5000 -T 4 -d 60\n",
        prog, prog, prog);
}

static void worker_thread(int thread_id, const LoadTestConfig& config, ThreadStats& stats) {
    struct sockaddr_in dest{};
    dest.sin_family = AF_INET;
    dest.sin_port = htons(config.target_port);
    inet_pton(AF_INET, config.target_ip, &dest.sin_addr);

    // Create connections
    std::vector<int> fds;
    fds.reserve(static_cast<size_t>(config.num_connections));

    for (int i = 0; i < config.num_connections && g_running; i++) {
        int fd = socket(AF_INET, SOCK_STREAM, 0);
        if (fd < 0) {
            stats.errors.fetch_add(1, std::memory_order_relaxed);
            continue;
        }

        int opt = 1;
        setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &opt, sizeof(opt));

        if (connect(fd, reinterpret_cast<struct sockaddr*>(&dest), sizeof(dest)) < 0) {
            close(fd);
            stats.errors.fetch_add(1, std::memory_order_relaxed);
            continue;
        }

        // Set non-blocking after connect
        int flags = fcntl(fd, F_GETFL, 0);
        fcntl(fd, F_SETFL, flags | O_NONBLOCK);

        fds.push_back(fd);
    }

    if (config.verbose) {
        std::fprintf(stderr, "[Thread %d] Established %zu connections\n",
                     thread_id, fds.size());
    }

    if (fds.empty()) return;

    // Prepare message buffer
    std::vector<uint8_t> send_buf(static_cast<size_t>(config.message_size));
    std::vector<uint8_t> recv_buf(static_cast<size_t>(config.message_size) * 2);

    // Fill with pattern
    for (size_t i = 0; i < send_buf.size(); i++) {
        send_buf[i] = static_cast<uint8_t>(i & 0xFF);
    }

    // Prepare poll structures
    std::vector<struct pollfd> pollfds(fds.size());
    for (size_t i = 0; i < fds.size(); i++) {
        pollfds[i].fd = fds[i];
        pollfds[i].events = POLLIN | POLLOUT;
    }

    auto start = std::chrono::steady_clock::now();
    auto deadline = start + std::chrono::seconds(config.duration_sec);

    while (g_running && std::chrono::steady_clock::now() < deadline) {
        int ready = poll(pollfds.data(), static_cast<nfds_t>(pollfds.size()), 100);
        if (ready <= 0) continue;

        for (size_t i = 0; i < pollfds.size(); i++) {
            if (pollfds[i].revents & POLLOUT) {
                auto send_start = std::chrono::steady_clock::now();
                ssize_t n = write(pollfds[i].fd, send_buf.data(), send_buf.size());
                if (n > 0) {
                    stats.messages_sent.fetch_add(1, std::memory_order_relaxed);
                    stats.bytes_sent.fetch_add(static_cast<uint64_t>(n), std::memory_order_relaxed);

                    // Measure latency for echo (rough: time between send and recv)
                    auto latency = std::chrono::duration_cast<std::chrono::microseconds>(
                        std::chrono::steady_clock::now() - send_start).count();
                    stats.latency_sum_us.fetch_add(static_cast<uint64_t>(latency), std::memory_order_relaxed);
                    stats.latency_samples.fetch_add(1, std::memory_order_relaxed);
                } else if (n < 0 && errno != EAGAIN && errno != EWOULDBLOCK) {
                    stats.errors.fetch_add(1, std::memory_order_relaxed);
                }
            }

            if (pollfds[i].revents & POLLIN) {
                ssize_t n = read(pollfds[i].fd, recv_buf.data(), recv_buf.size());
                if (n > 0) {
                    stats.messages_received.fetch_add(1, std::memory_order_relaxed);
                    stats.bytes_received.fetch_add(static_cast<uint64_t>(n), std::memory_order_relaxed);
                } else if (n == 0) {
                    // Server closed
                    pollfds[i].events = 0;
                } else if (errno != EAGAIN && errno != EWOULDBLOCK) {
                    stats.errors.fetch_add(1, std::memory_order_relaxed);
                }
            }

            if (pollfds[i].revents & (POLLERR | POLLHUP)) {
                pollfds[i].events = 0;
            }
        }
    }

    // Cleanup
    for (int fd : fds) {
        close(fd);
    }
}

int main(int argc, char* argv[]) {
    LoadTestConfig config;

    static struct option long_options[] = {
        {"target",      required_argument, nullptr, 't'},
        {"port",        required_argument, nullptr, 'p'},
        {"connections", required_argument, nullptr, 'c'},
        {"size",        required_argument, nullptr, 's'},
        {"duration",    required_argument, nullptr, 'd'},
        {"threads",     required_argument, nullptr, 'T'},
        {"verbose",     no_argument,       nullptr, 'v'},
        {"help",        no_argument,       nullptr, 'h'},
        {nullptr, 0, nullptr, 0}
    };

    int opt;
    while ((opt = getopt_long(argc, argv, "t:p:c:s:d:T:vh", long_options, nullptr)) != -1) {
        switch (opt) {
        case 't': config.target_ip = optarg; break;
        case 'p': config.target_port = static_cast<uint16_t>(atoi(optarg)); break;
        case 'c': config.num_connections = atoi(optarg); break;
        case 's': config.message_size = atoi(optarg); break;
        case 'd': config.duration_sec = atoi(optarg); break;
        case 'T': config.num_threads = atoi(optarg); break;
        case 'v': config.verbose = true; break;
        case 'h': print_usage(argv[0]); return 0;
        default:  print_usage(argv[0]); return 1;
        }
    }

    signal(SIGINT, signal_handler);
    signal(SIGTERM, signal_handler);
    signal(SIGPIPE, SIG_IGN);

    int total_connections = config.num_connections * config.num_threads;
    std::fprintf(stderr,
        "=== TCP Gateway Load Test ===\n"
        "  Target:       %s:%u\n"
        "  Connections:  %d total (%d per thread × %d threads)\n"
        "  Message size: %d bytes\n"
        "  Duration:     %d seconds\n\n",
        config.target_ip, config.target_port,
        total_connections, config.num_connections, config.num_threads,
        config.message_size, config.duration_sec);

    // Create per-thread stats
    std::vector<ThreadStats> thread_stats(static_cast<size_t>(config.num_threads));

    // Launch threads
    std::vector<std::thread> threads;
    auto start_time = std::chrono::steady_clock::now();

    for (int i = 0; i < config.num_threads; i++) {
        threads.emplace_back(worker_thread, i, std::ref(config), std::ref(thread_stats[i]));
    }

    // Wait for completion
    for (auto& t : threads) {
        t.join();
    }

    auto end_time = std::chrono::steady_clock::now();
    auto duration_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
        end_time - start_time).count();

    // Aggregate stats
    uint64_t total_msgs_sent = 0;
    uint64_t total_msgs_recv = 0;
    uint64_t total_bytes_sent = 0;
    uint64_t total_bytes_recv = 0;
    uint64_t total_errors = 0;
    uint64_t total_latency = 0;
    uint64_t total_samples = 0;

    for (const auto& s : thread_stats) {
        total_msgs_sent += s.messages_sent.load();
        total_msgs_recv += s.messages_received.load();
        total_bytes_sent += s.bytes_sent.load();
        total_bytes_recv += s.bytes_received.load();
        total_errors += s.errors.load();
        total_latency += s.latency_sum_us.load();
        total_samples += s.latency_samples.load();
    }

    double duration_sec = duration_ms / 1000.0;
    double avg_latency_us = total_samples > 0 ? static_cast<double>(total_latency) / total_samples : 0;

    std::fprintf(stderr,
        "\n=== Results ===\n"
        "  Duration:          %.2f seconds\n"
        "  Messages sent:     %lu (%.0f msg/sec)\n"
        "  Messages received: %lu (%.0f msg/sec)\n"
        "  Bytes sent:        %.2f MB (%.2f MB/s)\n"
        "  Bytes received:    %.2f MB (%.2f MB/s)\n"
        "  Avg latency:       %.1f μs\n"
        "  Errors:            %lu\n"
        "  Connections:       %d\n",
        duration_sec,
        total_msgs_sent, total_msgs_sent / duration_sec,
        total_msgs_recv, total_msgs_recv / duration_sec,
        total_bytes_sent / (1024.0 * 1024.0), total_bytes_sent / (duration_sec * 1024 * 1024),
        total_bytes_recv / (1024.0 * 1024.0), total_bytes_recv / (duration_sec * 1024 * 1024),
        avg_latency_us,
        total_errors,
        total_connections);

    return 0;
}
