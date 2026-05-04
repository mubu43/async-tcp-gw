/// Simple Echo Backend Server
/// Used for testing the TCP gateway. Echoes received data back to the client.
/// Supports multiple concurrent connections using epoll (lightweight).

#include <arpa/inet.h>
#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fcntl.h>
#include <getopt.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <signal.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <vector>

static volatile bool g_running = true;

static void signal_handler(int) {
    g_running = false;
}

struct BackendConfig {
    const char* bind_address = "127.0.0.1";
    uint16_t port = 9090;
    bool verbose = false;
};

static void set_nonblocking(int fd) {
    int flags = fcntl(fd, F_GETFL, 0);
    fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}

static void print_usage(const char* prog) {
    std::fprintf(stderr,
        "Echo Backend Server (for testing TCP gateway)\n"
        "Usage: %s [OPTIONS]\n\n"
        "Options:\n"
        "  -a, --address ADDR  Bind address (default: 127.0.0.1)\n"
        "  -p, --port PORT     Listen port (default: 9090)\n"
        "  -v, --verbose       Verbose logging\n"
        "  -h, --help          Show this help\n",
        prog);
}

int main(int argc, char* argv[]) {
    BackendConfig config;

    static struct option long_options[] = {
        {"address", required_argument, nullptr, 'a'},
        {"port",    required_argument, nullptr, 'p'},
        {"verbose", no_argument,       nullptr, 'v'},
        {"help",    no_argument,       nullptr, 'h'},
        {nullptr, 0, nullptr, 0}
    };

    int opt;
    while ((opt = getopt_long(argc, argv, "a:p:vh", long_options, nullptr)) != -1) {
        switch (opt) {
        case 'a': config.bind_address = optarg; break;
        case 'p': config.port = static_cast<uint16_t>(atoi(optarg)); break;
        case 'v': config.verbose = true; break;
        case 'h': print_usage(argv[0]); return 0;
        default:  print_usage(argv[0]); return 1;
        }
    }

    signal(SIGINT, signal_handler);
    signal(SIGTERM, signal_handler);
    signal(SIGPIPE, SIG_IGN);

    // Create listening socket
    int listen_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd < 0) { perror("socket"); return 1; }

    int opt_val = 1;
    setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &opt_val, sizeof(opt_val));
    setsockopt(listen_fd, IPPROTO_TCP, TCP_NODELAY, &opt_val, sizeof(opt_val));

    struct sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(config.port);
    inet_pton(AF_INET, config.bind_address, &addr.sin_addr);

    if (bind(listen_fd, reinterpret_cast<struct sockaddr*>(&addr), sizeof(addr)) < 0) {
        perror("bind"); close(listen_fd); return 1;
    }

    if (listen(listen_fd, 4096) < 0) {
        perror("listen"); close(listen_fd); return 1;
    }

    set_nonblocking(listen_fd);

    // Create epoll
    int epfd = epoll_create1(0);
    if (epfd < 0) { perror("epoll_create1"); close(listen_fd); return 1; }

    struct epoll_event ev{};
    ev.events = EPOLLIN;
    ev.data.fd = listen_fd;
    epoll_ctl(epfd, EPOLL_CTL_ADD, listen_fd, &ev);

    std::fprintf(stderr, "[Echo Backend] Listening on %s:%u\n",
                 config.bind_address, config.port);

    uint64_t total_connections = 0;
    uint64_t total_bytes = 0;
    std::vector<struct epoll_event> events(1024);
    char buffer[8192];

    while (g_running) {
        int nfds = epoll_wait(epfd, events.data(), static_cast<int>(events.size()), 1000);

        for (int i = 0; i < nfds; i++) {
            int fd = events[i].data.fd;

            if (fd == listen_fd) {
                // Accept new connections
                while (true) {
                    int client_fd = accept4(listen_fd, nullptr, nullptr, SOCK_NONBLOCK);
                    if (client_fd < 0) break;

                    setsockopt(client_fd, IPPROTO_TCP, TCP_NODELAY, &opt_val, sizeof(opt_val));

                    struct epoll_event client_ev{};
                    client_ev.events = EPOLLIN | EPOLLET;
                    client_ev.data.fd = client_fd;
                    epoll_ctl(epfd, EPOLL_CTL_ADD, client_fd, &client_ev);

                    total_connections++;
                    if (config.verbose) {
                        std::fprintf(stderr, "[Echo Backend] Accepted connection #%lu (fd=%d)\n",
                                     total_connections, client_fd);
                    }
                }
            } else {
                // Echo data
                while (true) {
                    ssize_t n = read(fd, buffer, sizeof(buffer));
                    if (n > 0) {
                        // Echo back
                        ssize_t written = 0;
                        while (written < n) {
                            ssize_t w = write(fd, buffer + written, static_cast<size_t>(n - written));
                            if (w <= 0) {
                                if (errno == EAGAIN || errno == EWOULDBLOCK) break;
                                goto close_fd;
                            }
                            written += w;
                        }
                        total_bytes += static_cast<uint64_t>(n);
                    } else if (n == 0) {
                        // Client disconnected
                        goto close_fd;
                    } else {
                        if (errno == EAGAIN || errno == EWOULDBLOCK) break;
                        goto close_fd;
                    }
                    continue;

                close_fd:
                    epoll_ctl(epfd, EPOLL_CTL_DEL, fd, nullptr);
                    close(fd);
                    if (config.verbose) {
                        std::fprintf(stderr, "[Echo Backend] Connection closed (fd=%d)\n", fd);
                    }
                    break;
                }
            }
        }
    }

    std::fprintf(stderr, "\n[Echo Backend] Shutting down. Total: %lu connections, %.2f MB echoed\n",
                 total_connections, total_bytes / (1024.0 * 1024.0));

    close(epfd);
    close(listen_fd);
    return 0;
}
