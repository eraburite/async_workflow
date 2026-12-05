// 全模块冒烟测试：不依赖 gtest，覆盖四层的基本可用性与跨模块链接。
#include <atomic>
#include <cassert>
#include <chrono>
#include <future>
#include <iostream>
#include <vector>

#include "artifact.hpp"

#include "base/Base.h"
#include "coroio/CoroIo.h"
#include "dagflow/DagFlow.h"
#include "threadpool/ThreadPool.h"

namespace {

struct IncTask : dagflow::DagTask {
    explicit IncTask(int* counter) : m_counter(counter) {}
    dagflow::DagStatus run(dagflow::RunContext&) override {
        ++*m_counter;
        return dagflow::DagStatus::success();
    }
    int* m_counter;
};

coroio::CoroTask<int> answer() {
    co_return 42;
}

void testBase() {
    TSpinLock lock;
    {
        std::lock_guard<TSpinLock> guard(lock);
        assert(lock.try_lock() == false);
    }
    assert(lock.try_lock() == true);
    lock.unlock();

    TSemaphore sem;
    assert(sem.wait_for(1) == false);
    sem.signal();
    assert(sem.wait_for(100) == true);

    tpbase::Stopwatch watch;
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
    assert(watch.elapsedMs() >= 1.0);
}

void testThreadPool() {
    ThreadPoolConfig cfg;
    cfg.MinThreadCount(2).MaxThreadCount(4);
    ThreadPool pool(cfg);

    std::atomic<int> sum{0};
    std::vector<std::future<void>> futures;
    for (int i = 0; i < 64; ++i) {
        futures.push_back(pool.SubmitJob([&sum] { sum.fetch_add(1, std::memory_order_relaxed); }));
    }
    for (auto& f : futures) {
        f.get();
    }
    pool.Flush();
    assert(sum.load() == 64);
    assert(pool.GetStatistics().submitted >= 64);
}

void testDagFlow() {
    ThreadPoolConfig cfg;
    cfg.MinThreadCount(2).MaxThreadCount(4);
    dagflow::DagPipeline pipeline(cfg);

    int a = 0;
    int b = 0;
    int c = 0;
    auto* ta = pipeline.addTask<IncTask>({}, "a", &a);
    auto* tb = pipeline.addTask<IncTask>({ta}, "b", &b);
    auto* tc = pipeline.addTask<IncTask>({tb}, "c", &c);
    (void)tc;

    auto wave = pipeline.execute(dagflow::ScheduleMode::Wave);
    assert(wave.isOK());
    assert(a == 1 && b == 1 && c == 1);

    a = b = c = 0;
    auto dynamic = pipeline.execute(dagflow::ScheduleMode::Dynamic);
    assert(dynamic.isOK());
    assert(a == 1 && b == 1 && c == 1);
    assert(pipeline.lastReport().completed == 3);
}

void testCoroIo() {
    auto task = answer();
    assert(task.get() == 42);
    assert(task.done());

    coroio::AsyncSemaphore sem(1);
    assert(sem.available() == 1);
    auto awaiter = sem.acquire();
    assert(awaiter.await_ready() == true);
    awaiter.await_resume();
    assert(sem.available() == 0);
    sem.release();
    assert(sem.available() == 1);
}

}  // namespace

int main() {
    std::cout << "artifact dir: " << ASYNC_WORKFLOW_ARTIFACT_DIR << '\n';
    testBase();
    testThreadPool();
    testDagFlow();
    testCoroIo();
    std::cout << "smoke tests: PASS\n";
    return 0;
}
