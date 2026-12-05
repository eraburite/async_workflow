// ThreadPool: per-thread affinity/priority visitor and ForeachThread overloads.

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <future>
#include <iostream>
#include <thread>
#include <vector>

#include "base/ThreadAffinity.h"
#include "threadpool/IThreadVisitor.h"
#include "threadpool/ThreadPool.h"
#include "threadpool/ThreadPoolConfig.h"

namespace {

class AffinityVisitor final : public IThreadVisitor {
public:
    using IThreadVisitor::VisitorStableThread;
    using IThreadVisitor::VisitorVariableThread;

    void VisitorStableThread(std::size_t index, tpaffinity::NativeHandle handle) override {
        Apply(index, handle);
    }

    void VisitorVariableThread(std::size_t index, tpaffinity::NativeHandle handle) override {
        Apply(index, handle);
    }

private:
    void Apply(std::size_t index, tpaffinity::NativeHandle handle) {
        const unsigned int cpus = std::thread::hardware_concurrency() == 0
                                      ? 1u
                                      : std::thread::hardware_concurrency();
        const unsigned int cpu = static_cast<unsigned int>(index % cpus);
        const bool affinityOk = tpaffinity::SetAffinity(handle, cpu);
        const int targetPriority = static_cast<int>(index % 3);
        const bool priorityOk = tpaffinity::SetPriority(handle, targetPriority);
        std::cout << "thread " << index << " cpu=" << cpu
                  << " affinityOk=" << (affinityOk ? 1 : 0)
                  << " priority=" << tpaffinity::GetPriority(handle)
                  << " priorityOk=" << (priorityOk ? 1 : 0) << "\n";
    }
};

}  // namespace

int main() {
    ThreadPoolConfig cfg;
    cfg.MinThreadCount(3).MaxThreadCount(3).EnableMonitor(false);
    ThreadPool pool(cfg);

    std::size_t visited = 0;
    pool.ForeachThread([&visited](std::size_t index) {
        (void)index;
        ++visited;
    });
    std::cout << "foreachIndexVisits=" << visited << "\n";

    std::size_t handleVisits = 0;
    pool.ForeachThread([&handleVisits](std::size_t index, tpaffinity::NativeHandle handle) {
        (void)index;
        if (handle != 0) {
            ++handleVisits;
        }
    });
    std::cout << "foreachHandleVisits=" << handleVisits << "\n";

    AffinityVisitor visitor;
    pool.ForeachThread(visitor);

    std::atomic<int> ran{0};
    std::vector<std::future<void>> futures;
    for (int i = 0; i < 12; ++i) {
        futures.push_back(pool.SubmitJob([&ran] { ran.fetch_add(1, std::memory_order_relaxed); }));
    }
    for (auto& future : futures) {
        future.get();
    }

    const bool ok = (visited == 3 && handleVisits == 3 && ran.load() == 12);
    std::cout << "tasksRun=" << ran.load() << " ok=" << (ok ? 1 : 0) << "\n";
    pool.Shutdown(ThreadPoolShutdownMode::eGraceful);
    return ok ? 0 : 1;
}
