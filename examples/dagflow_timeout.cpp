// DagFlow: element-level timeout strategies AsError / HoldByPipeline / NoHold.

#include <atomic>
#include <chrono>
#include <iostream>
#include <memory>
#include <thread>

#include "dagflow/DagFlow.h"

namespace {

struct SleepTask : dagflow::DagTask {
    SleepTask(std::shared_ptr<std::atomic<int>> counter, int sleepMs)
        : m_counter(std::move(counter)), m_sleepMs(sleepMs) {}
    dagflow::DagStatus run(dagflow::RunContext&) override {
        std::this_thread::sleep_for(std::chrono::milliseconds(m_sleepMs));
        m_counter->fetch_add(1, std::memory_order_relaxed);
        return dagflow::DagStatus::success();
    }
    std::shared_ptr<std::atomic<int>> m_counter;
    int m_sleepMs;
};

ThreadPoolConfig Config() {
    ThreadPoolConfig cfg;
    cfg.MinThreadCount(2).MaxThreadCount(2).EnableMonitor(false);
    return cfg;
}

long long ElapsedMs(const std::chrono::steady_clock::time_point& begin) {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::steady_clock::now() - begin)
        .count();
}

bool WaitFor(const std::shared_ptr<std::atomic<int>>& counter, int timeoutMs) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeoutMs);
    while (counter->load(std::memory_order_relaxed) == 0 &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return counter->load(std::memory_order_relaxed) == 1;
}

}  // namespace

int main() {
    const int sleepMs = 120;
    const int timeoutMs = 15;

    auto asErrorRan = std::make_shared<std::atomic<int>>(0);
    auto asErrorDownstream = std::make_shared<std::atomic<int>>(0);
    dagflow::DagPipeline asError(Config());
    auto* timedA = asError.addTask<SleepTask>({}, "timed_as_error", asErrorRan, sleepMs);
    timedA->setTimeout(timeoutMs, dagflow::TimeoutStrategy::AsError);
    asError.addTask<SleepTask>({timedA}, "after_error", asErrorDownstream, 0);
    const dagflow::DagStatus statusA = asError.execute();
    const dagflow::DagReport reportA = asError.lastReport();
    const bool asErrorOk = !statusA.isOK() && statusA.code() != 0 &&
                           asErrorDownstream->load() == 0 && reportA.skipped >= 1;

    auto holdRan = std::make_shared<std::atomic<int>>(0);
    dagflow::DagPipeline hold(Config());
    auto* timedH = hold.addTask<SleepTask>({}, "timed_hold", holdRan, sleepMs);
    timedH->setTimeout(timeoutMs, dagflow::TimeoutStrategy::HoldByPipeline);
    const auto beginH = std::chrono::steady_clock::now();
    const dagflow::DagStatus statusH = hold.execute();
    const long long holdWall = ElapsedMs(beginH);
    const dagflow::DagReport reportH = hold.lastReport();
    const bool holdOk = statusH.isOK() && holdWall >= 100 && holdRan->load() == 1 &&
                        reportH.completed == 1;

    auto noHoldRan = std::make_shared<std::atomic<int>>(0);
    dagflow::DagPipeline noHold(Config());
    auto* timedN = noHold.addTask<SleepTask>({}, "timed_no_hold", noHoldRan, sleepMs);
    timedN->setTimeout(timeoutMs, dagflow::TimeoutStrategy::NoHold);
    const auto beginN = std::chrono::steady_clock::now();
    const dagflow::DagStatus statusN = noHold.execute();
    const long long noHoldWall = ElapsedMs(beginN);
    const dagflow::DagReport reportN = noHold.lastReport();
    bool noHoldFinished = WaitFor(noHoldRan, 2000);
    const bool noHoldOk = statusN.isOK() && noHoldWall < 100 && reportN.completed == 0 &&
                          noHoldFinished;

    const bool ok = asErrorOk && holdOk && noHoldOk;
    std::cout << "AsError: code=" << statusA.code() << " skipped=" << reportA.skipped
              << " HoldByPipeline: wallMs=" << holdWall << " completed=" << reportH.completed
              << " NoHold: wallMs=" << noHoldWall << " completedAtExit=" << reportN.completed
              << " finishedLater=" << (noHoldFinished ? 1 : 0) << " ok=" << (ok ? 1 : 0) << "\n";
    return ok ? 0 : 1;
}
