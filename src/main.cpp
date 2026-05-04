#include "gateway.h"

#include <cstdio>
#include <cstdlib>
#include <csignal>
#include <getopt.h>

static gateway::Gateway* g_gateway = nullptr;

static void signal_handler(int) {
    if (g_gateway) {
        g_gateway->stop();
    }
}

static void print_usage(const char* program) {
    std::fprintf(stderr,
        "io_uring Async TCP Gateway\n"
        "Usage: %s [OPTIONS]\n\n"
        "Options:\n"
        "  -l, --listen ADDR:PORT   Frontend listen address (default: 0.0.0.0:8080)\n"
        "  -b, --backend ADDR:PORT  Backend target address (default: 127.0.0.1:9090)\n"
        "  -c, --cpu CPU            Pin event loop to CPU core\n"
        "  -r, --ring-size N        io_uring ring entries (default: 4096)\n"
        "  --no-splice              Disable splice (use read/write instead)\n"
        "  --no-multishot           Disable multishot accept\n"
        "  -v, --verbose            Verbose logging\n"
        "  -q, --quiet              Disable periodic stats\n"
        "  -h, --help               Show this help\n\n"
        "Examples:\n"
        "  %s -l 0.0.0.0:8080 -b 127.0.0.1:9090\n"
        "  %s -l 0.0.0.0:8080 -b 10.0.0.5:80 -c 2 --no-splice\n\n"
        "Requirements:\n"
        "  - Linux kernel 5.6+ (io_uring)\n"
        "  - Kernel 5.19+ for multishot accept\n"
        "  - liburing-dev installed\n",
        program, program, program);
}

static bool parse_address(const char* input, std::string& addr, uint16_t& port) {
    std::string s(input);
    auto colon = s.rfind(':');
    if (colon == std::string::npos) {
        return false;
    }
    addr = s.substr(0, colon);
    port = static_cast<uint16_t>(std::atoi(s.substr(colon + 1).c_str()));
    return port > 0;
}

int main(int argc, char* argv[]) {
    gateway::GatewayConfig config;

    static struct option long_options[] = {
        {"listen",       required_argument, nullptr, 'l'},
        {"backend",      required_argument, nullptr, 'b'},
        {"cpu",          required_argument, nullptr, 'c'},
        {"ring-size",    required_argument, nullptr, 'r'},
        {"no-splice",    no_argument,       nullptr, 'S'},
        {"no-multishot", no_argument,       nullptr, 'M'},
        {"verbose",      no_argument,       nullptr, 'v'},
        {"quiet",        no_argument,       nullptr, 'q'},
        {"help",         no_argument,       nullptr, 'h'},
        {nullptr, 0, nullptr, 0}
    };

    int opt;
    while ((opt = getopt_long(argc, argv, "l:b:c:r:vqh", long_options, nullptr)) != -1) {
        switch (opt) {
        case 'l':
            if (!parse_address(optarg, config.listen_address, config.listen_port)) {
                std::fprintf(stderr, "Invalid listen address: %s (expected ADDR:PORT)\n", optarg);
                return 1;
            }
            break;
        case 'b':
            if (!parse_address(optarg, config.backend_address, config.backend_port)) {
                std::fprintf(stderr, "Invalid backend address: %s (expected ADDR:PORT)\n", optarg);
                return 1;
            }
            break;
        case 'c':
            config.cpu_affinity = std::atoi(optarg);
            break;
        case 'r':
            config.ring_entries = static_cast<unsigned>(std::atoi(optarg));
            break;
        case 'S':
            config.use_splice = false;
            break;
        case 'M':
            config.use_multishot_accept = false;
            break;
        case 'v':
            config.verbose = true;
            break;
        case 'q':
            config.stats_interval_sec = 0;
            break;
        case 'h':
            print_usage(argv[0]);
            return 0;
        default:
            print_usage(argv[0]);
            return 1;
        }
    }

    // Signal handling
    struct sigaction sa{};
    sa.sa_handler = signal_handler;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0;
    sigaction(SIGINT, &sa, nullptr);
    sigaction(SIGTERM, &sa, nullptr);
    signal(SIGPIPE, SIG_IGN);

    try {
        gateway::Gateway gw(config);
        g_gateway = &gw;
        gw.run();
        g_gateway = nullptr;
    } catch (const std::exception& e) {
        std::fprintf(stderr, "[Gateway] Fatal: %s\n", e.what());
        return 1;
    }

    return 0;
}
