#include "pipeline.h"

#include <algorithm>
#include <chrono>
#include <cmath>
#include <stdexcept>

static std::uint64_t now_ns() {
    return (std::uint64_t)std::chrono::duration_cast<std::chrono::nanoseconds>(
               std::chrono::steady_clock::now().time_since_epoch())
        .count();
}

static void sleep_us(int us) {
    if (us <= 0) return;
    std::this_thread::sleep_for(std::chrono::microseconds(us));
}

BoundedQueue::BoundedQueue(std::size_t cap) : cap_(cap) {
    if (cap_ == 0) cap_ = 1;
}

void BoundedQueue::push(Packet p) {
    std::unique_lock<std::mutex> lk(mu_);
    cv_not_full_.wait(lk, [&]() { return closed_ || q_.size() < cap_; });
    if (closed_) {
        return;
    }
    q_.push(p);
    cv_not_empty_.notify_one();
}

bool BoundedQueue::pop(Packet& out) {
    std::unique_lock<std::mutex> lk(mu_);
    cv_not_empty_.wait(lk, [&]() { return closed_ || !q_.empty(); });
    if (q_.empty()) {
        return false;
    }
    out = q_.front();
    q_.pop();
    cv_not_full_.notify_one();
    return true;
}

void BoundedQueue::close() {
    {
        std::lock_guard<std::mutex> lk(mu_);
        closed_ = true;
    }
    cv_not_empty_.notify_all();
    cv_not_full_.notify_all();
}

Pipeline::Pipeline(std::size_t queue_cap, int encode_us, int process_us, int decode_us)
    : cap_(queue_cap),
      encode_us_(encode_us),
      process_us_(process_us),
      decode_us_(decode_us),
      q_in_(queue_cap),
      q_enc_(queue_cap),
      q_proc_(queue_cap),
      q_out_(queue_cap) {}

Pipeline::~Pipeline() {
    // Ensure threads are not left running.
    if (running_.load()) {
        q_in_.close();
        q_enc_.close();
        q_proc_.close();
        q_out_.close();
        if (t_enc_.joinable()) t_enc_.join();
        if (t_proc_.joinable()) t_proc_.join();
        if (t_dec_.joinable()) t_dec_.join();
        running_.store(false);
    }
}

void Pipeline::encode_loop() {
    Packet p{};
    while (q_in_.pop(p)) {
        sleep_us(encode_us_);
        q_enc_.push(p);
    }
    q_enc_.close();
}

void Pipeline::process_loop() {
    Packet p{};
    while (q_enc_.pop(p)) {
        sleep_us(process_us_);
        q_proc_.push(p);
    }
    q_proc_.close();
}

void Pipeline::decode_loop() {
    Packet p{};
    while (q_proc_.pop(p)) {
        sleep_us(decode_us_);
        p.t_end_ns = now_ns();
        q_out_.push(p);
    }
    q_out_.close();
}

PipeMetrics Pipeline::run(std::uint64_t packets) {
    if (running_.exchange(true)) {
        throw std::runtime_error("pipeline already running");
    }

    const std::uint64_t t0 = now_ns();

    t_enc_ = std::thread(&Pipeline::encode_loop, this);
    t_proc_ = std::thread(&Pipeline::process_loop, this);
    t_dec_ = std::thread(&Pipeline::decode_loop, this);

    // Produce packets
    for (std::uint64_t i = 0; i < packets; i++) {
        Packet p;
        p.id = i + 1;
        p.t0_ns = now_ns();
        p.t_end_ns = 0;
        q_in_.push(p);
    }
    q_in_.close();

    // Sink: consume output and compute latency
    std::vector<double> lat_ms;
    lat_ms.reserve((std::size_t)packets);

    Packet out{};
    while (q_out_.pop(out)) {
        if (out.t_end_ns >= out.t0_ns) {
            lat_ms.push_back(((double)(out.t_end_ns - out.t0_ns)) / 1e6);
        }
        if (lat_ms.size() >= packets) {
            // all packets observed
            break;
        }
    }

    if (t_enc_.joinable()) t_enc_.join();
    if (t_proc_.joinable()) t_proc_.join();
    if (t_dec_.joinable()) t_dec_.join();
    running_.store(false);

    const std::uint64_t t1 = now_ns();
    const double secs = (t1 > t0) ? ((double)(t1 - t0) / 1e9) : 1e-9;

    PipeMetrics m;
    m.packets = (std::uint64_t)lat_ms.size();
    if (!lat_ms.empty()) {
        double sum = 0.0;
        for (double x : lat_ms) sum += x;
        m.avg_latency_ms = sum / (double)lat_ms.size();

        // p95
        std::size_t idx = (std::size_t)std::ceil(0.95 * (double)lat_ms.size()) - 1;
        if (idx >= lat_ms.size()) idx = lat_ms.size() - 1;
        std::nth_element(lat_ms.begin(), lat_ms.begin() + (long)idx, lat_ms.end());
        m.p95_latency_ms = lat_ms[idx];
    }
    m.throughput_pps = (double)m.packets / secs;
    return m;
}
