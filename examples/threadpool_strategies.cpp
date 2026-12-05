// ThreadPool: dispatch/scheduling/scaling strategies plus thread log callbacks.

#include <atomic>
#include <chrono>
#include <cstddef>
#include <future>
#include <iostream>
#include <memory>
#include <string>
#include <vector>

#include "threadpool/ThreadPool.h"
#include "threadpool/ThreadPoolConfig.h"
#include "threadpool/strategies/HashStripingStrategy.h"
#include "threadpool/strategies/LeastLoadStrategy.h"
#include "threadpool/strategies/PrioritySchedulingStrategy.h"
#include "threadpool/strategies/RoundRobinStrategy.h"

namespace {

// Custom scaling policy: expand when the public queue is backed up.
class BacklogScaling final : public IScalingStrategy {
public:
    explicit BacklogScaling(std::shared_ptr<std::atomic<int>> expansions)
        : m_expansions(std::move(expansions)) {}

    ScalingAction Evaluate(const ThreadPoolContext& ctx, int threshold) override {
        const bool backlogged = ctx.publicQueueBacklog + ctx.privateQueueBacklog >
                                static_cast<std::size_t>(threshold > 0 ? threshold : 2);
        if (backlogged && ctx.threadCount < ctx.maxThreadCount) {
            m_expansions->fetch_add(1, std::memory_order_relaxed);
            return ScalingAction::eExpand;
        }
        if (!backlogged && ctx.threadCount > ctx.minThreadCount) {
            return ScalingAction::eShrink;
        }
        return ScalingAction::eNone;
    }

private:
    std::shared_ptr<std::atomic<int>> m_expansions;
};

}  // namespace

int main() {
    // Strategy behavior can be inspected without starting a pool.
    ThreadPoolContext ctx;
    RoundRobinStrategy roundRobin({0, 1, 2});
    const int rr0 = roundRobin.GetTargetIndex("same-key", ctx);
    const int rr1 = roundRobin.GetTargetIndex("same-key", ctx);
    HashStripingStrategy striping({0, 1, 2});
    const int hs0 = striping.GetTargetIndex("order-42", ctx);
    const int hs1 = striping.GetTargetIndex("order-42", ctx);
    LeastLoadStrategy leastLoad;
    leastLoad.UpdateCandidates({0, 1, 2});
    leastLoad.SetPendingCount(0, 9);
    leastLoad.SetPendingCount(1, 1);
    leastLoad.SetPendingCount(2, 4);
    const int least = leastLoad.GetTargetIndex("any", ctx);

    std::cout << "roundRobin=" << rr0 << "," << rr1 << " hashStriping=" << hs0 << "," << hs1
              << " leastLoad=" << least << "\n";

    auto starts = std::make_shared<std::atomic<int>>(0);
    auto stops = std::make_shared<std::atomic<int>>(0);
    auto expansions = std::make_shared<std::atomic<int>>(0);

    ThreadPoolConfig cfg;
    cfg.MinThreadCount(2).MaxThreadCount(4).EnableMonitor(true)
        .CheckScalingTimeInterval(std::chrono::milliseconds(10))
        .PrimaryQueueThreshold(2)
        .SetDispatchStrategy(std::make_shared<RoundRobinStrategy>())
        .SetSchedulingStrategy(std::make_shared<PrioritySchedulingStrategy>())
        .SetScalingStrategy(std::make_shared<BacklogScaling>(expansions));

    auto onStart = [starts] { starts->fetch_add(1, std::memory_order_relaxed); };
    auto onStop = [stops] { stops->fetch_add(1, std::memory_order_relaxed); };
    ThreadPool pool(cfg, onStart, onStop);

    std::vector<std::future<int>> futures;
    for (int i = 0; i < 40; ++i) {
        const int priority = (i % 5 == 0) ? -2 : 1;
        futures.push_back(pool.SubmitJob("orders", priority, std::chrono::milliseconds{0},
                                         [i] { return i * i; }));
    }

    int checksum = 0;
    for (auto& future : futures) {
        checksum += future.get();
    }
    pool.Shutdown(ThreadPoolShutdownMode::eGraceful);

    int expected = 0;
    for (int i = 0; i < 40; ++i) {
        expected += i * i;
    }
    const bool strategyOk = (rr0 == 0 && rr1 == 1 && hs0 == hs1 && least == 1);
    const bool poolOk = (checksum == expected && starts->load() >= 2 &&
                         stops->load() == starts->load());
    std::cout << "checksum=" << checksum << " threadStarts=" << starts->load()
              << " threadStops=" << stops->load() << " expansions=" << expansions->load()
              << " ok=" << ((strategyOk && poolOk) ? 1 : 0) << "\n";
    return (strategyOk && poolOk) ? 0 : 1;
}
