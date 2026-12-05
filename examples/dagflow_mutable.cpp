// DagFlow: runtime fan-out count read from the blackboard, executed in Dynamic mode.

#include <atomic>
#include <functional>
#include <future>
#include <iostream>
#include <memory>
#include <mutex>
#include <utility>
#include <vector>

#include "dagflow/DagFlow.h"

namespace {

struct FnTask : dagflow::DagTask {
    using Fn = std::function<dagflow::DagStatus(dagflow::RunContext&)>;
    explicit FnTask(Fn fn) : m_fn(std::move(fn)) {}
    dagflow::DagStatus run(dagflow::RunContext& ctx) override { return m_fn(ctx); }
    Fn m_fn;
};

struct FanoutState {
    std::mutex mutex;
    std::vector<long long> partial;
    std::atomic<int> launched{0};
};

}  // namespace

int main() {
    ThreadPoolConfig cfg;
    cfg.MinThreadCount(3).MaxThreadCount(3).EnableMonitor(false);
    dagflow::DagPipeline pipeline(cfg);

    const int upper = 200;
    const long long expected = static_cast<long long>(upper) * (upper + 1) / 2;
    pipeline.createParam<int>("shards", 3);
    pipeline.createParam<long long>("total", 0);

    auto state = std::make_shared<FanoutState>();
    auto verified = std::make_shared<std::atomic<bool>>(false);

    auto* dispatcher = pipeline.addTask<FnTask>(
        {}, "dispatcher",
        FnTask::Fn([state, upper](dagflow::RunContext& ctx) {
            const int shards = *ctx.param<int>("shards");
            {
                std::lock_guard<std::mutex> lock(state->mutex);
                state->partial.assign(static_cast<std::size_t>(shards), 0);
                state->launched.store(0, std::memory_order_relaxed);
            }

            std::vector<std::future<long long>> futures;
            futures.reserve(static_cast<std::size_t>(shards));
            for (int shard = 0; shard < shards; ++shard) {
                futures.push_back(ctx.submitAsync([state, shard, shards, upper]() -> long long {
                    long long local = 0;
                    for (int value = shard + 1; value <= upper; value += shards) {
                        local += value;
                    }
                    {
                        std::lock_guard<std::mutex> lock(state->mutex);
                        state->partial[static_cast<std::size_t>(shard)] = local;
                        state->launched.fetch_add(1, std::memory_order_relaxed);
                    }
                    return local;
                }));
            }
            for (auto& future : futures) {
                (void)future.get();
            }

            long long total = 0;
            {
                std::lock_guard<std::mutex> lock(state->mutex);
                for (long long part : state->partial) {
                    total += part;
                }
            }
            *ctx.param<long long>("total") = total;
            return dagflow::DagStatus::success();
        }));

    pipeline.addTask<FnTask>({dispatcher}, "verifier",
                             FnTask::Fn([state, verified, expected](dagflow::RunContext& ctx) {
                                 const bool valid =
                                     (*ctx.param<long long>("total") == expected &&
                                      state->launched.load(std::memory_order_relaxed) ==
                                          static_cast<int>(state->partial.size()));
                                 verified->store(valid, std::memory_order_relaxed);
                                 return dagflow::DagStatus::success();
                             }));

    const dagflow::DagStatus first = pipeline.execute(dagflow::ScheduleMode::Dynamic);
    const dagflow::DagReport firstReport = pipeline.lastReport();
    const long long firstTotal = *pipeline.params().find<long long>("total");
    const int firstLaunched = state->launched.load(std::memory_order_relaxed);
    const bool firstOk = first.isOK() && verified->load() && firstTotal == expected && firstLaunched == 3 &&
                         firstReport.completed == 2;

    // Change only the blackboard value: the same graph fans out to a different width.
    *pipeline.params().find<int>("shards") = 5;
    verified->store(false, std::memory_order_relaxed);
    const dagflow::DagStatus second = pipeline.execute(dagflow::ScheduleMode::Wave);
    const long long secondTotal = *pipeline.params().find<long long>("total");
    const int secondLaunched = state->launched.load(std::memory_order_relaxed);
    const bool secondOk = second.isOK() && verified->load() && secondTotal == expected &&
                          secondLaunched == 5;

    const bool ok = firstOk && secondOk;
    std::cout << "dynamic: shards=" << firstLaunched << " total=" << firstTotal
              << " wave: shards=" << secondLaunched << " total=" << secondTotal
              << " expected=" << expected << " ok=" << (ok ? 1 : 0) << "\n";
    return ok ? 0 : 1;
}
