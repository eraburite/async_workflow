// base 容器/队列吞吐基准。
// 只使用 google benchmark 经典 API：for (auto _ : state) + BENCHMARK + BENCHMARK_MAIN。
// 每个 benchmark 函数内的可变状态都是局部变量，不同 benchmark 调用之间不共享，
// 因此不存在跨 benchmark 的数据竞态。重量级 setup 放在计时循环之前
// （google benchmark 的计时从第一个 for 迭代开始），循环内只测量目标操作。

#include <benchmark/benchmark.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstddef>
#include <thread>
#include <vector>

#include "base/Distance.h"
#include "base/LruCache.h"
#include "base/queue/CircularQueue.h"
#include "base/queue/ThreadSafeDeQueue.h"

namespace {

// ---------------------------------------------------------------------------
// 1) ThreadSafeDeQueue 单入单出（SPSC）交接吞吐
// ---------------------------------------------------------------------------
// 生产者是函数内启动的独立线程（单入），消费者是 benchmark 线程本身（单出）。
// 生产者启动与 join 都在计时循环之外，不污染测量值。
static void BM_ThreadSafeDeQueue_SpscHandoff(benchmark::State& state) {
    struct Harness {
        ThreadSafeDeQueue<std::uint64_t> queue;
        std::atomic<bool> stop{false};
        std::atomic<std::uint64_t> produced{0};
    };

    Harness harness;
    constexpr std::size_t kMaxBacklog = 4096;  // 背压上限，防止生产快于消费时无限增长

    std::thread producer([&harness] {
        std::uint64_t seq = 0;
        while (!harness.stop.load(std::memory_order_relaxed)) {
            if (harness.queue.size() < kMaxBacklog) {
                harness.queue.push_back(++seq);
                harness.produced.fetch_add(1, std::memory_order_relaxed);
            } else {
                std::this_thread::yield();
            }
        }
    });

    for (auto _ : state) {
        // 正常路径生产者始终存活，超时参数只用于收尾阶段的防御。
        const auto value = harness.queue.pop(1000);
        if (value) {
            benchmark::DoNotOptimize(*value);
        }
    }

    harness.stop.store(true, std::memory_order_relaxed);
    harness.queue.stop();  // 唤醒可能仍在等待的消费者
    producer.join();
    state.counters["produced"] =
        static_cast<double>(harness.produced.load(std::memory_order_relaxed));
}
BENCHMARK(BM_ThreadSafeDeQueue_SpscHandoff);

// ---------------------------------------------------------------------------
// 2) CircularQueue 满容覆盖（overrun）吞吐
// ---------------------------------------------------------------------------
static void BM_CircularQueue_Overwrite(benchmark::State& state) {
    const std::size_t capacity = static_cast<std::size_t>(state.range(0));
    CircularQueue<std::uint64_t> queue(capacity);
    const std::size_t pushesPerIter = capacity * 4;  // 4 倍容量确保走满容覆盖分支

    for (auto _ : state) {
        std::uint64_t sink = 0;
        for (std::size_t i = 0; i < pushesPerIter; ++i) {
            queue.push_back(static_cast<std::uint64_t>(i));
        }
        const auto front = queue.try_front();
        if (front) {
            sink = *front;
        }
        benchmark::DoNotOptimize(sink);
        benchmark::DoNotOptimize(queue.overrun_counter());
    }
    state.SetBytesProcessed(static_cast<std::int64_t>(state.iterations()) *
                            static_cast<std::int64_t>(pushesPerIter * sizeof(std::uint64_t)));
}
BENCHMARK(BM_CircularQueue_Overwrite)->RangeMultiplier(4)->Range(64, 4096);

// ---------------------------------------------------------------------------
// 3) LruCache 命中路径吞吐
// ---------------------------------------------------------------------------
static void BM_LruCache_Hit(benchmark::State& state) {
    const std::size_t capacity = static_cast<std::size_t>(state.range(0));
    LruCache<int, std::uint64_t> cache(capacity);
    for (std::size_t i = 0; i < capacity; ++i) {
        cache.put(static_cast<int>(i), static_cast<std::uint64_t>(i) * 7ULL);
    }

    constexpr std::size_t kGetsPerIter = 256;
    std::size_t cursor = 0;
    for (auto _ : state) {
        std::uint64_t acc = 0;
        for (std::size_t i = 0; i < kGetsPerIter; ++i) {
            // key 始终落在 [0, capacity) 内，测量的是纯命中路径（含 splice 刷新热度）。
            const int key = static_cast<int>((cursor + i) % capacity);
            const std::uint64_t* value = cache.get(key);
            if (value != nullptr) {
                acc += *value;
            }
        }
        cursor += kGetsPerIter;
        benchmark::DoNotOptimize(acc);
    }
    state.counters["capacity"] = static_cast<double>(capacity);
}
BENCHMARK(BM_LruCache_Hit)->RangeMultiplier(2)->Range(64, 8192);

// ---------------------------------------------------------------------------
// 4) DistanceCalculator 批量距离吞吐
// ---------------------------------------------------------------------------
static void BM_Distance_Batch(benchmark::State& state) {
    const std::size_t rows = static_cast<std::size_t>(state.range(0));
    const std::size_t dims = static_cast<std::size_t>(state.range(1));

    std::vector<std::vector<double>> left(rows, std::vector<double>(dims));
    std::vector<std::vector<double>> right(rows, std::vector<double>(dims));
    for (std::size_t r = 0; r < rows; ++r) {
        for (std::size_t d = 0; d < dims; ++d) {
            left[r][d] = static_cast<double>((r + d) % 17) * 0.5;
            right[r][d] = static_cast<double>((r * 3 + d) % 23) * 0.25;
        }
    }
    tpbase::DistanceCalculator calculator(tpbase::DistanceType::Euclidean);

    for (auto _ : state) {
        const std::vector<double> result = calculator.calculateBatch(left, right);
        benchmark::DoNotOptimize(result.data());
        benchmark::DoNotOptimize(result.size());
    }
    state.SetBytesProcessed(static_cast<std::int64_t>(state.iterations()) *
                            static_cast<std::int64_t>(rows * dims * 2 * sizeof(double)));
}
BENCHMARK(BM_Distance_Batch)->Args({64, 8})->Args({256, 64})->Args({1024, 128});

}  // namespace

BENCHMARK_MAIN();
