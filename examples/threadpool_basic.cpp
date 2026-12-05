// ThreadPool: submit jobs, collect futures, sum a range in parallel.

#include <chrono>
#include <cstdint>
#include <future>
#include <iostream>
#include <numeric>
#include <vector>

#include "base/Stopwatch.h"
#include "threadpool/ThreadPool.h"
#include "threadpool/ThreadPoolConfig.h"

namespace {

ThreadPoolConfig FixedPool(std::size_t threads) {
    ThreadPoolConfig cfg;
    cfg.MinThreadCount(threads).MaxThreadCount(threads).EnableMonitor(false);
    return cfg;
}

}  // namespace

int main() {
    const int taskCount = 8;
    const int perTask = 20000;
    ThreadPool pool(FixedPool(4));
    Stopwatch watch;

    std::vector<std::future<std::int64_t>> futures;
    futures.reserve(static_cast<std::size_t>(taskCount));
    for (int t = 0; t < taskCount; ++t) {
        futures.push_back(pool.SubmitJob([t, perTask]() -> std::int64_t {
            const int first = t * perTask + 1;
            const int last = (t + 1) * perTask;
            std::int64_t sum = 0;
            for (int i = first; i <= last; ++i) {
                sum += i;
            }
            return sum;
        }));
    }

    std::int64_t total = 0;
    for (auto& future : futures) {
        total += future.get();
    }

    const int n = taskCount * perTask;
    const std::int64_t expected = static_cast<std::int64_t>(n) * (n + 1) / 2;
    const bool ok = (total == expected);

    std::cout << "tasks=" << taskCount << " range=1.." << n << " sum=" << total
              << " expected=" << expected << " ok=" << (ok ? 1 : 0)
              << " elapsedMs=" << watch.elapsedMs() << "\n";
    pool.Shutdown(ThreadPoolShutdownMode::eGraceful);
    return ok ? 0 : 1;
}
