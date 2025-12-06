#include <atomic>
#include <chrono>
#include <cstdint>
#include <iostream>
#include <optional>
#include <string>
#include <thread>
#include <vector>

struct MarketData {
    std::string symbol;
    double price{};
    std::int64_t size{};
    std::uint64_t seq{};
    std::chrono::steady_clock::time_point enqueue_ts{};
};

class SpscRingBuffer {
public:
    explicit SpscRingBuffer(std::size_t capacity)
        : capacity_(roundUpToPowerOfTwo(capacity)),
          mask_(capacity_ - 1),
          buffer_(capacity_) {}

    bool push(const MarketData &md) {
        auto head = head_.load(std::memory_order_relaxed);
        auto nextHead = head + 1;
        if (nextHead - tail_.load(std::memory_order_acquire) > capacity_) {
            return false;
        }

        buffer_[head & mask_] = md;
        head_.store(nextHead, std::memory_order_release);
        return true;
    }

    std::optional<MarketData> pop() {
        auto tail = tail_.load(std::memory_order_relaxed);
        if (tail == head_.load(std::memory_order_acquire)) {
            return std::nullopt;
        }

        MarketData md = buffer_[tail & mask_];
        tail_.store(tail + 1, std::memory_order_release);
        return md;
    }

    bool empty() const {
        return tail_.load(std::memory_order_acquire) ==
               head_.load(std::memory_order_acquire);
    }

private:
    static std::size_t roundUpToPowerOfTwo(std::size_t x) {
        if (x < 2) return 2;
        --x;
        for (std::size_t i = 1; i < sizeof(std::size_t) * 8; i <<= 1) {
            x |= x >> i;
        }
        return x + 1;
    }

    const std::size_t capacity_;
    const std::size_t mask_;
    std::vector<MarketData> buffer_;

    std::atomic<std::uint64_t> head_{0};
    std::atomic<std::uint64_t> tail_{0};
};

int main() {
    constexpr std::size_t QUEUE_CAPACITY = 1024;
    constexpr int NUM_MESSAGES = 10000;

    SpscRingBuffer queue(QUEUE_CAPACITY);
    std::atomic<bool> running{true};

    struct StrategyState {
        double last_price = 0.0;
        double pnl = 0.0;
        std::uint64_t trades = 0;
    } strategy;

    std::thread consumer([&]() {
        std::uint64_t processed = 0;
        std::chrono::microseconds max_latency{0};

        while (true) {
            auto msg = queue.pop();
            if (!msg) {
                if (!running.load(std::memory_order_acquire) && queue.empty()) {
                    break;
                }
                std::this_thread::sleep_for(std::chrono::microseconds(50));
                continue;
            }

            processed++;
            auto now = std::chrono::steady_clock::now();
            auto latency = std::chrono::duration_cast<std::chrono::microseconds>(
                now - msg->enqueue_ts);
            if (latency > max_latency) {
                max_latency = latency;
            }

            if (strategy.last_price != 0.0) {
                double diff = msg->price - strategy.last_price;
                strategy.pnl += diff * msg->size;
                strategy.trades++;
            }
            strategy.last_price = msg->price;

            if (processed % 1000 == 0) {
                std::cout << "Processed=" << processed
                          << " symbol=" << msg->symbol
                          << " price=" << msg->price
                          << " latency(us)=" << latency.count()
                          << " max_latency(us)=" << max_latency.count()
                          << " pnl=" << strategy.pnl
                          << '\n';
            }
        }

        std::cout << "Consumer exiting. Total processed=" << processed
                  << ", trades=" << strategy.trades
                  << ", final PnL=" << strategy.pnl << std::endl;
    });

    std::thread producer([&]() {
        std::uint64_t seq = 0;
        std::vector<std::string> symbols{"EURUSD", "AAPL", "MSFT", "BTCUSD"};

        for (int i = 0; i < NUM_MESSAGES; ++i) {
            MarketData md;
            md.symbol = symbols[static_cast<std::size_t>(i) % symbols.size()];
            md.price = 100.0 + (i % 100) * 0.01;
            md.size = 100 + (i % 50);
            md.seq = ++seq;
            md.enqueue_ts = std::chrono::steady_clock::now();

            while (!queue.push(md)) {
                std::this_thread::sleep_for(std::chrono::microseconds(10));
            }
        }

        running.store(false, std::memory_order_release);
        std::cout << "Producer done" << std::endl;
    });

    producer.join();
    consumer.join();

    return 0;
}
