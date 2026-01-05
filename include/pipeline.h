#pragma once

#include <atomic>
#include <cstdint>
#include <condition_variable>
#include <mutex>
#include <queue>
#include <thread>
#include <vector>

struct Packet {
    std::uint64_t id;
    std::uint64_t t0_ns;
    std::uint64_t t_end_ns;
};

class BoundedQueue {
public:
    explicit BoundedQueue(std::size_t cap);

    void push(Packet p);
    bool pop(Packet& out);

    void close();

private:
    std::size_t cap_;
    std::mutex mu_;
    std::condition_variable cv_not_full_;
    std::condition_variable cv_not_empty_;
    std::queue<Packet> q_;
    bool closed_ = false;
};

struct PipeMetrics {
    std::uint64_t packets = 0;
    double avg_latency_ms = 0.0;
    double p95_latency_ms = 0.0;
    double throughput_pps = 0.0;
};

class Pipeline {
public:
    Pipeline(std::size_t queue_cap, int encode_us, int process_us, int decode_us);
    ~Pipeline();

    Pipeline(const Pipeline&) = delete;
    Pipeline& operator=(const Pipeline&) = delete;

    PipeMetrics run(std::uint64_t packets);

private:
    void encode_loop();
    void process_loop();
    void decode_loop();

    std::size_t cap_;
    int encode_us_;
    int process_us_;
    int decode_us_;

    BoundedQueue q_in_;
    BoundedQueue q_enc_;
    BoundedQueue q_proc_;
    BoundedQueue q_out_;

    std::thread t_enc_;
    std::thread t_proc_;
    std::thread t_dec_;

    std::atomic<bool> running_{false};
};
