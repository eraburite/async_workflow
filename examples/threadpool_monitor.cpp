// ThreadPool: monitor thread, statistics snapshot, and statistics callback.

#include <atomic>
#include <chrono>
#include <cstddef>
#include <functional>
#include <future>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <thread>
#include <vector>

#include "threadpool/ThreadPool.h"
#include "threadpool/ThreadPoolConfig.h"

namespace {

bool WaitFor(const std::function<bool()>& predicate, std::chrono::milliseconds timeout) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (predicate()) {
            return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return predicate();
}

}  // namespace

int main() {
    ThreadPoolConfig cfg;
    cfg.MinThreadCount(2).MaxThreadCount(4).EnableMonitor(true)
        .CheckScalingTimeInterval(std::chrono::milliseconds(10));

    auto callbackCalls = std::make_shared<std::atomic<int>>(0);
    auto lastSubmitted = std::make_shared<std::atomic<std::size_t>>(0);
    ThreadPool pool(cfg);
    // The facade installs the callback; the config-owned callback is not read by the pool.
    pool.SetStatisticsCallback([callbackCalls, lastSubmitted](const ThreadPoolStatistics& stats) {
        callbackCalls->fetch_add(1, std::memory_order_relaxed);
        lastSubmitted->store(stats.submitted, std::memory_order_relaxed);
    });

    const int total = 60;
    const int failing = 3;
    std::vector<std::future<int>> futures;
    futures.reserve(static_cast<std::size_t>(total));
    for (int i = 0; i < total; ++i) {
        futures.push_back(pool.SubmitJob([i, failing, total]() -> int {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
            if (i >= total - failing) {
                throw std::runtime_error("sample failure");
            }
            return i;
        }));
    }

    int received = 0;
    for (auto& future : futures) {
        try {
            received += future.get();
        } catch (const std::runtime_error&) {
            // Expected for the last few jobs.
        }
    }
    const bool callbackSeen = WaitFor(
        [callbackCalls] { return callbackCalls->load(std::memory_order_relaxed) > 0; },
        std::chrono::milliseconds(1000));

    const ThreadPoolStatistics stats = pool.GetStatistics();
    const int expectedSum = (total - failing) * (total - failing - 1) / 2;
    const bool ok = (stats.submitted == static_cast<std::size_t>(total) &&
                     stats.completed == static_cast<std::size_t>(total - failing) &&
                     stats.failed == static_cast<std::size_t>(failing) && received == expectedSum &&
                     callbackSeen);

    std::cout << "submitted=" << stats.submitted << " completed=" << stats.completed
              << " failed=" << stats.failed << " avgExecUs=" << stats.AvgExecutionTimeUs()
              << " avgWaitUs=" << stats.AvgWaitTimeUs() << " callbackCalls="
              << callbackCalls->load(std::memory_order_relaxed)
              << " lastSubmitted=" << lastSubmitted->load(std::memory_order_relaxed)
              << " ok=" << (ok ? 1 : 0) << "\n";
    pool.Shutdown(ThreadPoolShutdownMode::eGraceful);
    return ok ? 0 : 1;
}
