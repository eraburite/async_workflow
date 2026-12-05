// DagFlow: cancel, yield/resume and cooperative hold through RunContext.

#include <atomic>
#include <chrono>
#include <iostream>
#include <memory>
#include <thread>

#include "dagflow/DagFlow.h"

namespace {

struct CountTask : dagflow::DagTask {
    explicit CountTask(std::shared_ptr<std::atomic<int>> counter) : m_counter(std::move(counter)) {}
    dagflow::DagStatus run(dagflow::RunContext&) override {
        m_counter->fetch_add(1, std::memory_order_relaxed);
        return dagflow::DagStatus::success();
    }
    std::shared_ptr<std::atomic<int>> m_counter;
};

struct CancelOnceTask : CountTask {
    CancelOnceTask(dagflow::DagPipeline* pipeline, std::shared_ptr<std::atomic<int>> counter,
                   std::shared_ptr<std::atomic<bool>> once)
        : CountTask(std::move(counter)), m_pipeline(pipeline), m_once(std::move(once)) {}
    dagflow::DagStatus run(dagflow::RunContext& ctx) override {
        CountTask::run(ctx);
        if (m_once->exchange(false, std::memory_order_acq_rel)) {
            m_pipeline->cancel();
        }
        return dagflow::DagStatus::success();
    }
    dagflow::DagPipeline* m_pipeline;
    std::shared_ptr<std::atomic<bool>> m_once;
};

struct YieldOnceTask : CountTask {
    YieldOnceTask(dagflow::DagPipeline* pipeline, std::shared_ptr<std::atomic<int>> counter,
                  std::shared_ptr<std::atomic<bool>> once,
                  std::shared_ptr<std::atomic<bool>> yielded)
        : CountTask(std::move(counter)),
          m_pipeline(pipeline),
          m_once(std::move(once)),
          m_yielded(std::move(yielded)) {}
    dagflow::DagStatus run(dagflow::RunContext& ctx) override {
        CountTask::run(ctx);
        if (m_once->exchange(false, std::memory_order_acq_rel)) {
            m_yielded->store(true, std::memory_order_release);
            m_pipeline->yield();
        }
        return dagflow::DagStatus::success();
    }
    dagflow::DagPipeline* m_pipeline;
    std::shared_ptr<std::atomic<bool>> m_once;
    std::shared_ptr<std::atomic<bool>> m_yielded;
};

struct HoldTask : dagflow::DagTask {
    HoldTask(std::shared_ptr<std::atomic<int>> counter, std::shared_ptr<std::atomic<bool>> started,
             std::shared_ptr<bool> sawCancel)
        : m_counter(std::move(counter)),
          m_started(std::move(started)),
          m_sawCancel(std::move(sawCancel)) {}
    dagflow::DagStatus run(dagflow::RunContext& ctx) override {
        m_counter->fetch_add(1, std::memory_order_relaxed);
        m_started->store(true, std::memory_order_release);
        while (!ctx.cancelled()) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        *m_sawCancel = true;
        return dagflow::DagStatus::success();
    }
    std::shared_ptr<std::atomic<int>> m_counter;
    std::shared_ptr<std::atomic<bool>> m_started;
    std::shared_ptr<bool> m_sawCancel;
};

ThreadPoolConfig Config() {
    ThreadPoolConfig cfg;
    cfg.MinThreadCount(2).MaxThreadCount(2).EnableMonitor(false);
    return cfg;
}

template <class Predicate>
bool WaitFor(Predicate predicate, int timeoutMs) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeoutMs);
    while (!predicate() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::yield();
    }
    return predicate();
}

}  // namespace

int main() {
    // Phase 1: cancel stops scheduling; a later execute resets the control flags.
    auto cancelHead = std::make_shared<std::atomic<int>>(0);
    auto cancelTail = std::make_shared<std::atomic<int>>(0);
    auto cancelOnce = std::make_shared<std::atomic<bool>>(true);
    dagflow::DagPipeline cancelledPipeline(Config());
    dagflow::DagPipeline* p1 = &cancelledPipeline;
    auto* head1 = cancelledPipeline.addTask<CancelOnceTask>({}, "cancel_head", p1, cancelHead,
                                                             cancelOnce);
    cancelledPipeline.addTask<CountTask>({head1}, "after_cancel", cancelTail);
    const dagflow::DagStatus cancelled = cancelledPipeline.execute();
    const bool cancelOk = cancelled.code() == -2 && cancelHead->load() == 1 &&
                          cancelTail->load() == 0 && cancelledPipeline.isCancelled();
    const dagflow::DagStatus rerun = cancelledPipeline.execute();
    const bool rerunOk = rerun.isOK() && cancelTail->load() == 1 &&
                         !cancelledPipeline.isCancelled();

    // Phase 2: yield blocks dispatch until resume is called from another thread.
    auto yieldHead = std::make_shared<std::atomic<int>>(0);
    auto yieldTail = std::make_shared<std::atomic<int>>(0);
    auto yieldOnce = std::make_shared<std::atomic<bool>>(true);
    auto yielded = std::make_shared<std::atomic<bool>>(false);
    dagflow::DagPipeline yieldPipeline(Config());
    dagflow::DagPipeline* p2 = &yieldPipeline;
    auto* head2 = yieldPipeline.addTask<YieldOnceTask>({}, "yield_head", p2, yieldHead, yieldOnce,
                                                        yielded);
    yieldPipeline.addTask<CountTask>({head2}, "after_yield", yieldTail);
    auto observedWhilePaused = std::make_shared<std::atomic<int>>(-1);
    std::thread resumer([p2, yielded, yieldTail, observedWhilePaused] {
        WaitFor([yielded] { return yielded->load(std::memory_order_acquire); }, 1000);
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        observedWhilePaused->store(yieldTail->load(std::memory_order_relaxed));
        p2->resume();
    });
    const dagflow::DagStatus resumed = yieldPipeline.execute();
    resumer.join();
    const bool yieldOk = resumed.isOK() && observedWhilePaused->load() == 0 &&
                         yieldHead->load() == 1 && yieldTail->load() == 1;

    // Phase 3: a task polls ctx.cancelled() and exits cooperatively.
    auto holdHead = std::make_shared<std::atomic<int>>(0);
    auto holdTail = std::make_shared<std::atomic<int>>(0);
    auto started = std::make_shared<std::atomic<bool>>(false);
    auto sawCancel = std::make_shared<bool>(false);
    dagflow::DagPipeline holdPipeline(Config());
    dagflow::DagPipeline* p3 = &holdPipeline;
    auto* head3 = holdPipeline.addTask<HoldTask>({}, "holder", holdHead, started, sawCancel);
    holdPipeline.addTask<CountTask>({head3}, "after_hold", holdTail);
    std::thread canceller([p3, started] {
        WaitFor([started] { return started->load(std::memory_order_acquire); }, 1000);
        p3->cancel();
    });
    const dagflow::DagStatus held = holdPipeline.execute();
    canceller.join();
    const bool holdOk = held.code() == -2 && *sawCancel && holdHead->load() == 1 &&
                        holdTail->load() == 0;

    const bool ok = cancelOk && rerunOk && yieldOk && holdOk;
    std::cout << "cancelCode=" << cancelled.code() << " rerunCode=" << rerun.code()
              << " yieldObservedPaused=" << observedWhilePaused->load()
              << " holdCode=" << held.code() << " ok=" << (ok ? 1 : 0) << "\n";
    return ok ? 0 : 1;
}
