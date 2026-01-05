#include "pipeline.h"

#include <cstdio>
#include <cstdlib>
#include <string>

struct Args {
    std::uint64_t packets = 50000;
    std::size_t queue_cap = 256;
    int encode_us = 40;
    int process_us = 80;
    int decode_us = 40;
};

static Args parse(int argc, char** argv) {
    Args a;
    for (int i = 1; i < argc; i++) {
        std::string s = argv[i];
        if (s == "--help") {
            std::printf("Usage: packet_sim [--packets N] [--queue N] [--encode-us N] [--process-us N] [--decode-us N]\n");
            std::exit(0);
        }
        if (s == "--packets" && i + 1 < argc) a.packets = (std::uint64_t)std::strtoull(argv[++i], nullptr, 10);
        else if (s == "--queue" && i + 1 < argc) a.queue_cap = (std::size_t)std::strtoull(argv[++i], nullptr, 10);
        else if (s == "--encode-us" && i + 1 < argc) a.encode_us = std::atoi(argv[++i]);
        else if (s == "--process-us" && i + 1 < argc) a.process_us = std::atoi(argv[++i]);
        else if (s == "--decode-us" && i + 1 < argc) a.decode_us = std::atoi(argv[++i]);
    }
    if (a.queue_cap == 0) a.queue_cap = 1;
    return a;
}

int main(int argc, char** argv) {
    Args args = parse(argc, argv);

    Pipeline p(args.queue_cap, args.encode_us, args.process_us, args.decode_us);
    PipeMetrics m = p.run(args.packets);

    std::printf("packets=%llu\n", (unsigned long long)m.packets);
    std::printf("avg_latency_ms=%.3f\n", m.avg_latency_ms);
    std::printf("p95_latency_ms=%.3f\n", m.p95_latency_ms);
    std::printf("throughput_pps=%.0f\n", m.throughput_pps);

    return 0;
}
