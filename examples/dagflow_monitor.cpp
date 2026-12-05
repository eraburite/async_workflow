// DagFlow: interceptors, report callback, graph-level and pool-level statistics.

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

}  // namespace

int main() {
    ThreadPoolConfig cfg;
    cfg.MinThreadCount(2).MaxThreadCount(2).EnableMonitor(false);

    dagflow::TimingRecorder recorder;
    dagflow::DagPipeline pipeline(cfg);
    pipeline.addInterceptor(recorder.interceptor());

    auto before = std::make_shared<std::atomic<int>>(0);
    auto after = std::make_shared<std::atomic<int>>(0);
    dagflow::TaskInterceptor counter;
    counter.beforeRun = [before](const dagflow::DagTask&) {
        before->fetch_add(1, std::memory_order_relaxed);
    };
    counter.afterRun = [after](const dagflow::DagTask&, const dagflow::DagStatus&) {
        after->fetch_add(1, std::memory_order_relaxed);
    };
    pipeline.addInterceptor(counter);

    auto calls = std::make_shared<std::atomic<int>>(0);
    auto reportCode = std::make_shared<int>(0);
    auto reportWallUs = std::make_shared<long long>(0);
    dagflow::DagPipeline* self = &pipeline;
    pipeline.setReportCallback([self, calls, reportCode, reportWallUs](const dagflow::DagStatus& s) {
        calls->fetch_add(1, std::memory_order_relaxed);
        *reportCode = s.code();
        *reportWallUs = self->lastReport().wallUs;
    });

    auto* a = pipeline.addTask<FnTask>({}, "stage_a", FnTask::Fn([](dagflow::RunContext&) {
        std::this_thread::sleep_for(std::chrono::milliseconds(3));
        return dagflow::DagStatus::success();
    }));
    auto* b = pipeline.addTask<FnTask>({a}, "stage_b", FnTask::Fn([](dagflow::RunContext&) {
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
        return dagflow::DagStatus::success();
    }));
    pipeline.addTask<FnTask>({b}, "stage_c", FnTask::Fn([](dagflow::RunContext&) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        return dagflow::DagStatus::success();
    }));

    const dagflow::DagStatus status = pipeline.execute();
    const dagflow::DagReport report = pipeline.lastReport();
    const ThreadPoolStatistics poolStats = pipeline.poolStatistics();
    const dagflow::PerfMap perf = recorder.snapshot();

    const bool ok = status.isOK() && calls->load() == 1 && *reportCode == 0 &&
                    before->load() == 3 && after->load() == 3 && report.started == 3 &&
                    report.completed == 3 && report.maxParallelism == 1 &&
                    poolStats.completed >= 3 && perf.size() == 3 && *reportWallUs > 0;

    std::cout << "graph: started=" << report.started << " completed=" << report.completed
              << " wallUs=" << report.wallUs << " callbackCalls=" << calls->load() << "\n";
    std::cout << "pool: submitted=" << poolStats.submitted << " completed=" << poolStats.completed
              << " avgExecUs=" << poolStats.AvgExecutionTimeUs() << "\n";
    std::cout << "perfNodes=" << perf.size() << " stageB avgUs="
              << (perf.count("stage_b")
                      ? static_cast<double>(perf.at("stage_b").totalUs) / perf.at("stage_b").count
                      : 0.0)
              << " ok=" << (ok ? 1 : 0) << "\n";
    return ok ? 0 : 1;
}
