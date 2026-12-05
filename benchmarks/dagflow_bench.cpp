// dagflow 基准：链式、扇出、Wave vs Dynamic 三种对比（DF-DESIGN §9 明确列出）。
// 只使用 google benchmark 经典 API：for (auto _ : state) + BENCHMARK + BENCHMARK_MAIN。
//
// 共享状态说明：流水线在每个迭代内局部构造，构图与析构（含池 join）都放在
// state.PauseTiming()/ResumeTiming() 的暂停区间内，只测量 execute() 本身。
// 流水线对象不跨 benchmark 调用共享，因此没有竞态或残留图状态。

#include <benchmark/benchmark.h>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

#include "dagflow/DagFlow.h"

namespace {

ThreadPoolConfig dagflowBenchConfig() {
    ThreadPoolConfig cfg;
    cfg.MinThreadCount(2).MaxThreadCount(4).EnableMonitor(false)
       .ShutdownMode(ThreadPoolShutdownMode::eGraceful);
    return cfg;
}

// 真实 CPU 负载：每任务一段定长整数运算，结果留在成员中供 DoNotOptimize 观察。
struct BurnTask : dagflow::DagTask {
    BurnTask(int workUnits, std::atomic<std::int64_t>* counter)
        : workUnits_(workUnits), counter_(counter) {}

    dagflow::DagStatus run(dagflow::RunContext&) override {
        std::uint64_t acc = 0;
        for (int i = 0; i < workUnits_; ++i) {
            acc = acc * 6364136223846793005ULL + static_cast<std::uint64_t>(i) + 1ULL;
        }
        result_ = acc;
        if (counter_ != nullptr) {
            counter_->fetch_add(1, std::memory_order_relaxed);
        }
        return dagflow::DagStatus::success();
    }

    int workUnits_;
    std::atomic<std::int64_t>* counter_;
    std::uint64_t result_ = 0;
};

// ---------------------------------------------------------------------------
// 1) 链式 DAG：长度由 Arg 指定（Wave 模式）
// ---------------------------------------------------------------------------
static void BM_DagFlow_Chain(benchmark::State& state) {
    const std::size_t length = static_cast<std::size_t>(state.range(0));

    for (auto _ : state) {
        state.PauseTiming();
        {
            dagflow::DagPipeline pipeline(dagflowBenchConfig());
            std::atomic<std::int64_t> completed{0};
            dagflow::DagTask* previous = nullptr;
            for (std::size_t i = 0; i < length; ++i) {
                std::vector<dagflow::DagTask*> deps;
                if (previous != nullptr) {
                    deps.push_back(previous);
                }
                previous = pipeline.addTask<BurnTask>(
                    deps, "chain-" + std::to_string(i), 128, &completed);
            }
            state.ResumeTiming();

            const dagflow::DagStatus status = pipeline.execute(dagflow::ScheduleMode::Wave);
            benchmark::DoNotOptimize(status.code());
            benchmark::DoNotOptimize(completed.load(std::memory_order_relaxed));

            state.PauseTiming();
        }  // 流水线在此析构并 join worker，处于计时暂停区间
        state.ResumeTiming();
    }
    state.counters["nodes"] = static_cast<double>(length);
}
BENCHMARK(BM_DagFlow_Chain)->Arg(8)->Arg(32)->Arg(128);

// ---------------------------------------------------------------------------
// 2) 扇出 DAG：一个根 + N 个叶子（Wave 模式）
// ---------------------------------------------------------------------------
static void BM_DagFlow_FanOut(benchmark::State& state) {
    const std::size_t width = static_cast<std::size_t>(state.range(0));

    for (auto _ : state) {
        state.PauseTiming();
        {
            dagflow::DagPipeline pipeline(dagflowBenchConfig());
            std::atomic<std::int64_t> completed{0};
            dagflow::DagTask* root =
                pipeline.addTask<BurnTask>({}, "root", 128, &completed);
            for (std::size_t i = 0; i < width; ++i) {
                pipeline.addTask<BurnTask>(
                    {root}, "leaf-" + std::to_string(i), 128, &completed);
            }
            state.ResumeTiming();

            const dagflow::DagStatus status = pipeline.execute(dagflow::ScheduleMode::Wave);
            benchmark::DoNotOptimize(status.code());
            benchmark::DoNotOptimize(completed.load(std::memory_order_relaxed));

            state.PauseTiming();
        }
        state.ResumeTiming();
    }
    state.counters["nodes"] = static_cast<double>(width + 1);
}
BENCHMARK(BM_DagFlow_FanOut)->Arg(8)->Arg(32)->Arg(128);

// ---------------------------------------------------------------------------
// 3) Wave vs Dynamic：同一张含长尾节点的分层图，两种模式各跑一组
// ---------------------------------------------------------------------------
// 4 层 x 8 节点，层间两两依赖；每层 0 号节点是长尾任务，用于放大
// "整轮同步点" 与 "完成即派发" 的差异。
static void BM_DagFlow_WaveVsDynamic(benchmark::State& state) {
    const dagflow::ScheduleMode mode = state.range(0) == 0
                                           ? dagflow::ScheduleMode::Wave
                                           : dagflow::ScheduleMode::Dynamic;
    constexpr std::size_t kLayers = 4;
    constexpr std::size_t kWidth = 8;

    for (auto _ : state) {
        state.PauseTiming();
        {
            dagflow::DagPipeline pipeline(dagflowBenchConfig());
            std::atomic<std::int64_t> completed{0};
            std::vector<dagflow::DagTask*> previous;
            for (std::size_t layer = 0; layer < kLayers; ++layer) {
                std::vector<dagflow::DagTask*> current;
                for (std::size_t i = 0; i < kWidth; ++i) {
                    std::vector<dagflow::DagTask*> deps;
                    if (!previous.empty()) {
                        deps.push_back(previous[i]);
                        deps.push_back(previous[(i + 1) % kWidth]);
                    }
                    const int work = (i == 0) ? 2000 : 128;  // 长尾任务
                    current.push_back(pipeline.addTask<BurnTask>(
                        deps,
                        "n-" + std::to_string(layer) + "-" + std::to_string(i),
                        work, &completed));
                }
                previous = current;
            }
            state.ResumeTiming();

            const dagflow::DagStatus status = pipeline.execute(mode);
            benchmark::DoNotOptimize(status.code());
            benchmark::DoNotOptimize(completed.load(std::memory_order_relaxed));

            state.PauseTiming();
        }
        state.ResumeTiming();
    }
    state.counters["mode"] = static_cast<double>(state.range(0));  // 0=Wave, 1=Dynamic
    state.counters["nodes"] = static_cast<double>(kLayers * kWidth);
}
BENCHMARK(BM_DagFlow_WaveVsDynamic)->ArgName("mode")->Arg(0)->Arg(1);

}  // namespace

BENCHMARK_MAIN();
