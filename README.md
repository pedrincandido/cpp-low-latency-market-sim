# C++ Low-Latency Market Data Simulation

This is a small C++17 experiment I built to refresh my modern C++ and low-latency skills in a context similar to electronic trading.

The program simulates:

- a **market data feed handler** thread producing ticks
- a **strategy / engine event loop** thread consuming ticks
- a **lock-free single-producer / single-consumer ring buffer** between them
- **end-to-end latency measurement** in microseconds
- a very simple toy "strategy" that tracks PnL based on price changes

The goal is not to be a full trading system, but to exercise patterns that are common in quant environments: event loops, lock-free queues, cache-friendly data structures and deterministic latency.

---

## Architecture

- `MarketData`  
  A simple struct representing a market tick (symbol, price, size, sequence number and enqueue timestamp).

- `SpscRingBuffer`  
  A single-producer / single-consumer ring buffer implemented with:

  - power-of-two capacity and bit-masking (`index & mask_`) for cheap modulo
  - `std::atomic<uint64_t>` head/tail indices
  - acquire/release memory ordering
  - no mutexes in the hot path

  This is a common building block to connect a feed handler to a matching engine or strategy with minimal overhead.

- **Producer thread**  
  Generates synthetic market data and pushes it into the ring buffer, simulating a market data feed handler.

- **Consumer thread**  
  Acts as a simple event loop:
  
  - pops messages from the ring buffer  
  - measures latency between enqueue and processing  
  - updates a trivial PnL calculation based on price changes

---

## Key C++ / Systems Concepts

- C++17 (`std::thread`, `std::atomic`, `std::optional`, `std::chrono`)
- lock-free single-producer / single-consumer queue
- memory ordering with `memory_order_acquire` / `memory_order_release`
- cache-friendly ring buffer with power-of-two capacity
- separation of producer/consumer responsibilities
- basic latency profiling

---

## Build & Run

```bash
g++ -std=c++17 -O2 spsc_market.cpp -lpthread -o spsc_market
./spsc_market
