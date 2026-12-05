// 线程池提交吞吐 + 分派策略/调度策略/内置预设对比。
// 只使用 google benchmark 经典 API：for (auto _ : state) + BENCHMARK + BENCHMARK_MAIN。
//
// 共享状态说明：
//   - BM_ThreadPool_SubmitAndWait / BM_ThreadPool_SubmitBatch 的池在函数内、
//     计时循环外构造，只被当前 benchmark 调用使用，不与其它 benchmark 共享。
//   - 对比类 benchmark 每轮迭代局部构造线程池，构造与析构（join worker）用
//     state.PauseTiming()/ResumeTiming() 排除；池不跨 benchmark 共享，
//     因此没有竞态，也不依赖全局可变状态。

#include <benchmark/benchmark.h>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <future>
#include <memory>
#include <string>
#include <vector>

#include "threadpool/ThreadPool.h"
#include "threadpool/ThreadPoolConfig.h"
#include "threadpool/strategies/HashStripingStrategy.h"
#include "threadpool/strategies/LeastLoadStrategy.h"
#include "threadpool/strategies/LifoSchedulingStrategy.h"
#include "threadpool/strategies/RoundRobinStrategy.h"

namespace {

// 固定的真实负载：避免 SubmitJob 只测量空函数调度。
std::int64_t burnCpu(std::int64_t seed) {
    std::int64_t acc = seed;
    for (int i = 0; i < 64; ++i) {
        acc = acc * 6364136223846793005LL + static_cast<std::int64_t>(i) + 1;
    }
    return acc;
}

std::vector<std::future<std::int64_t>> submitBatch(ThreadPool& pool, std::size_t count,
                                                   const std::string* routingKeys) {
    std::vector<std::future<std::int64_t>> futures;
    futures.reserve(count);
    for (std::size_t i = 0; i < count; ++i) {
        if (routingKeys == nullptr) {
            futures.push_back(pool.SubmitJob([](std::int64_t x) { return burnCpu(x); },
                                             static_cast<std::int64_t>(i)));
        } else {
            futures.push_back(pool.SubmitJob(routingKeys[i].c_str(), 0,
                                             std::chrono::milliseconds(0),
                                             [](std::int64_t x) { return burnCpu(x); },
                                             static_cast<std::int64_t>(i)));
        }
    }
    return futures;
}

std::int64_t waitAll(std::vector<std::future<std::int64_t>>& futures) {
    std::int64_t acc = 0;
    for (auto& future : futures) {
        acc += future.get();
    }
    return acc;
}

// ---------------------------------------------------------------------------
// 1) 单次 SubmitJob + future.get() 往返
// ---------------------------------------------------------------------------
static void BM_ThreadPool_SubmitAndWait(benchmark::State& state) {
    ThreadPoolConfig cfg;
    cfg.MinThreadCount(2).MaxThreadCount(2).EnableMonitor(false);
    ThreadPool pool(cfg);  // 循环外构造：google benchmark 从第一个 for 迭代才开始计时

    std::int64_t sink = 0;
    std::int64_t seed = 0;
    for (auto _ : state) {
        auto future = pool.SubmitJob([](std::int64_t x) { return burnCpu(x); }, seed++);
        sink += future.get();
        benchmark::DoNotOptimize(sink);
    }
    state.counters["completed"] = static_cast<double>(pool.GetStatistics().completed);
}
BENCHMARK(BM_ThreadPool_SubmitAndWait);

// ---------------------------------------------------------------------------
// 2) 批量提交吞吐（range = 每轮提交的任务数）
// ---------------------------------------------------------------------------
static void BM_ThreadPool_SubmitBatch(benchmark::State& state) {
    const std::size_t jobs = static_cast<std::size_t>(state.range(0));
    ThreadPoolConfig cfg;
    cfg.MinThreadCount(2).MaxThreadCount(4).EnableMonitor(false);
    ThreadPool pool(cfg);

    for (auto _ : state) {
        auto futures = submitBatch(pool, jobs, nullptr);
        const std::int64_t acc = waitAll(futures);
        benchmark::DoNotOptimize(acc);
    }
    state.SetItemsProcessed(static_cast<std::int64_t>(state.iterations()) *
                            static_cast<std::int64_t>(jobs));
}
BENCHMARK(BM_ThreadPool_SubmitBatch)->RangeMultiplier(4)->Range(4, 1024);

// ---------------------------------------------------------------------------
// 3) 内置预设对比：Default / CpuBound / SingleThreaded / HighThroughput
// ---------------------------------------------------------------------------
enum class PresetKind {
    Default = 0, CpuBound = 1, SingleThreaded = 2,
    HighThroughput = 3, IoBound = 4, LowLatency = 5
};

ThreadPoolConfig makePreset(PresetKind kind) {
    switch (kind) {
        case PresetKind::CpuBound:       return ThreadPoolConfig::CpuBound();
        case PresetKind::SingleThreaded: return ThreadPoolConfig::SingleThreaded();
        case PresetKind::HighThroughput: return ThreadPoolConfig::HighThroughput();
        case PresetKind::IoBound:        return ThreadPoolConfig::IoBound();
        case PresetKind::LowLatency:     return ThreadPoolConfig::LowLatency();
        case PresetKind::Default:
        default:                         return ThreadPoolConfig::Default();
    }
}

static void BM_ThreadPool_PresetCompare(benchmark::State& state) {
    const PresetKind kind = static_cast<PresetKind>(state.range(0));
    constexpr std::size_t kJobsPerIter = 32;

    for (auto _ : state) {
        state.PauseTiming();
        {
            ThreadPool pool(makePreset(kind));
            state.ResumeTiming();

            auto futures = submitBatch(pool, kJobsPerIter, nullptr);
            const std::int64_t acc = waitAll(futures);
            benchmark::DoNotOptimize(acc);

            state.PauseTiming();
        }  // 池在此析构并 join worker，处于计时暂停区间
        state.ResumeTiming();
    }
    state.counters["preset"] = static_cast<double>(state.range(0));
}
BENCHMARK(BM_ThreadPool_PresetCompare)
    ->ArgName("preset")
    ->Arg(static_cast<int>(PresetKind::Default))
    ->Arg(static_cast<int>(PresetKind::CpuBound))
    ->Arg(static_cast<int>(PresetKind::SingleThreaded))
    ->Arg(static_cast<int>(PresetKind::HighThroughput))
    ->Arg(static_cast<int>(PresetKind::IoBound))
    ->Arg(static_cast<int>(PresetKind::LowLatency));

// ---------------------------------------------------------------------------
// 4) 分派策略对比：RoundRobin / LeastLoad / HashStriping（带 routingKey）
// ---------------------------------------------------------------------------
enum class DispatchKind { RoundRobin = 0, LeastLoad = 1, HashStriping = 2 };

std::shared_ptr<IDispatchStrategy> makeDispatch(DispatchKind kind) {
    switch (kind) {
        case DispatchKind::LeastLoad:    return std::make_shared<LeastLoadStrategy>();
        case DispatchKind::HashStriping: return std::make_shared<HashStripingStrategy>();
        case DispatchKind::RoundRobin:
        default:                         return std::make_shared<RoundRobinStrategy>();
    }
}

static void BM_ThreadPool_DispatchStrategyCompare(benchmark::State& state) {
    const DispatchKind kind = static_cast<DispatchKind>(state.range(0));
    constexpr std::size_t kJobsPerIter = 32;

    std::vector<std::string> routingKeys;
    routingKeys.reserve(kJobsPerIter);
    for (std::size_t i = 0; i < kJobsPerIter; ++i) {
        routingKeys.push_back("key-" + std::to_string(i % 8));
    }

    for (auto _ : state) {
        state.PauseTiming();
        {
            ThreadPoolConfig cfg;
            cfg.MinThreadCount(4).MaxThreadCount(4).EnableMonitor(false)
               .EnablePrivateQueue(4).SetDispatchStrategy(makeDispatch(kind));
            ThreadPool pool(cfg);
            state.ResumeTiming();

            auto futures = submitBatch(pool, kJobsPerIter, routingKeys.data());
            const std::int64_t acc = waitAll(futures);
            benchmark::DoNotOptimize(acc);

            state.PauseTiming();
        }
        state.ResumeTiming();
    }
    state.counters["dispatch"] = static_cast<double>(state.range(0));
}
BENCHMARK(BM_ThreadPool_DispatchStrategyCompare)
    ->ArgName("dispatch")
    ->Arg(static_cast<int>(DispatchKind::RoundRobin))
    ->Arg(static_cast<int>(DispatchKind::LeastLoad))
    ->Arg(static_cast<int>(DispatchKind::HashStriping));

// ---------------------------------------------------------------------------
// 5) 公共队列调度策略对比：FIFO（默认） vs LIFO
// ---------------------------------------------------------------------------
static void BM_ThreadPool_SchedulingStrategyCompare(benchmark::State& state) {
    const bool useLifo = state.range(0) != 0;
    constexpr std::size_t kJobsPerIter = 64;

    for (auto _ : state) {
        state.PauseTiming();
        {
            ThreadPoolConfig cfg;
            cfg.MinThreadCount(2).MaxThreadCount(2).EnableMonitor(false);
            if (useLifo) {
                cfg.SetSchedulingStrategy(std::make_shared<LifoSchedulingStrategy>());
            }
            ThreadPool pool(cfg);
            state.ResumeTiming();

            auto futures = submitBatch(pool, kJobsPerIter, nullptr);
            const std::int64_t acc = waitAll(futures);
            benchmark::DoNotOptimize(acc);

            state.PauseTiming();
        }
        state.ResumeTiming();
    }
    state.counters["scheduling"] = static_cast<double>(state.range(0));
}
BENCHMARK(BM_ThreadPool_SchedulingStrategyCompare)
    ->ArgName("scheduling")
    ->Arg(0)  // FIFO
    ->Arg(1); // LIFO

}  // namespace

BENCHMARK_MAIN();
