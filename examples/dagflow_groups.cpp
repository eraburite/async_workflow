// DagFlow: TaskGroup, ChoiceTask, PredicateTask and SomeTask.

#include <atomic>
#include <chrono>
#include <functional>
#include <iostream>
#include <memory>
#include <thread>
#include <utility>

#include "dagflow/DagFlow.h"

namespace {

struct FnTask : dagflow::DagTask {
    using Fn = std::function<dagflow::DagStatus(dagflow::RunContext&)>;
    explicit FnTask(Fn fn) : m_fn(std::move(fn)) {}
    dagflow::DagStatus run(dagflow::RunContext& ctx) override { return m_fn(ctx); }
    Fn m_fn;
};

struct ParamChoice : dagflow::ChoiceTask {
    std::size_t select(const dagflow::RunContext& ctx, std::size_t count) const override {
        const int* pick = ctx.param<int>("pick");
        if (pick == nullptr || *pick < 0 || static_cast<std::size_t>(*pick) >= count) {
            return count;  // Out of range: every child is skipped.
        }
        return static_cast<std::size_t>(*pick);
    }
};

bool WaitFor(const std::function<bool()>& predicate, int timeoutMs) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeoutMs);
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
    cfg.MinThreadCount(3).MaxThreadCount(3).EnableMonitor(false);
    dagflow::DagPipeline pipeline(cfg);
    pipeline.createParam<int>("pick", 1);
    pipeline.createParam<int>("flag", 7);

    auto picked = std::make_shared<std::atomic<int>>(-1);
    auto hits = std::make_shared<std::atomic<int>>(0);
    auto groupRuns = std::make_shared<std::atomic<int>>(0);
    auto someDone = std::make_shared<std::atomic<int>>(0);

    auto* group = pipeline.addTask<dagflow::TaskGroup>({}, "group");
    auto* first = group->addChild<FnTask>({}, "inner_a", FnTask::Fn([groupRuns](
        dagflow::RunContext&) {
        groupRuns->fetch_add(1, std::memory_order_relaxed);
        return dagflow::DagStatus::success();
    }));
    group->addChild<FnTask>({first}, "inner_b", FnTask::Fn([groupRuns](dagflow::RunContext&) {
        groupRuns->fetch_add(1, std::memory_order_relaxed);
        return dagflow::DagStatus::success();
    }));

    auto* choice = pipeline.addTask<ParamChoice>({}, "choice");
    for (int i = 0; i < 3; ++i) {
        choice->addChild<FnTask>({}, "pick" + std::to_string(i),
                                 FnTask::Fn([picked, i](dagflow::RunContext&) {
                                     picked->store(i, std::memory_order_relaxed);
                                     return dagflow::DagStatus::success();
                                 }));
    }

    auto* predicate = pipeline.addTask<dagflow::PredicateTask>({}, "predicate");
    predicate->addMatched<FnTask>(
        [](const dagflow::RunContext& ctx) { return *ctx.param<int>("flag") == 7; },
        {}, "hit", FnTask::Fn([hits](dagflow::RunContext&) {
            hits->fetch_add(1, std::memory_order_relaxed);
            return dagflow::DagStatus::success();
        }));
    for (int i = 0; i < 2; ++i) {
        predicate->addMatched<FnTask>(
            [](const dagflow::RunContext&) { return false; }, {},
            "miss" + std::to_string(i), FnTask::Fn([](dagflow::RunContext&) {
                return dagflow::DagStatus::success();
            }));
    }

    auto* some = pipeline.addTask<dagflow::SomeTask>({}, "some");
    some->setThreshold(2);
    const int sleeps[] = {5, 10, 120, 150};
    for (int i = 0; i < 4; ++i) {
        some->addChild<FnTask>({}, "worker" + std::to_string(i),
                               FnTask::Fn([someDone, ms = sleeps[i]](dagflow::RunContext&) {
                                   std::this_thread::sleep_for(std::chrono::milliseconds(ms));
                                   someDone->fetch_add(1, std::memory_order_relaxed);
                                   return dagflow::DagStatus::success();
                               }));
    }

    const dagflow::DagStatus status = pipeline.execute(dagflow::ScheduleMode::Wave);
    const bool tailFinished = WaitFor(
        [someDone] { return someDone->load(std::memory_order_relaxed) == 4; }, 2000);
    const dagflow::DagReport report = pipeline.lastReport();

    const bool ok = status.isOK() && group->childCount() == 2 && groupRuns->load() == 2 &&
                    picked->load() == 1 && hits->load() == 1 && some->threshold() == 2 &&
                    tailFinished && report.skipped >= 2;
    std::cout << "groupChildren=" << group->childCount() << " groupRuns=" << groupRuns->load()
              << " selected=" << picked->load() << " predicateHits=" << hits->load()
              << " someDone=" << someDone->load() << " skipped=" << report.skipped
              << " ok=" << (ok ? 1 : 0) << "\n";
    return ok ? 0 : 1;
}
