// DagFlow: diamond DAG with a type-safe blackboard (ParamStore).

#include <functional>
#include <iostream>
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
    dagflow::DagPipeline pipeline(cfg);

    pipeline.createParam<int>("base", 21);
    pipeline.createParam<int>("seed", 0);
    pipeline.createParam<int>("left", 0);
    pipeline.createParam<int>("right", 0);
    pipeline.createParam<int>("total", 0);

    auto* root = pipeline.addTask<FnTask>({}, "root", FnTask::Fn([](dagflow::RunContext& ctx) {
        *ctx.param<int>("seed") = *ctx.param<int>("base") * 2;
        return dagflow::DagStatus::success();
    }));
    auto* left = pipeline.addTask<FnTask>({root}, "left", FnTask::Fn([](dagflow::RunContext& ctx) {
        *ctx.param<int>("left") = *ctx.param<int>("seed") + 3;
        return dagflow::DagStatus::success();
    }));
    auto* right = pipeline.addTask<FnTask>({root}, "right", FnTask::Fn([](dagflow::RunContext& ctx) {
        *ctx.param<int>("right") = *ctx.param<int>("seed") * 3;
        return dagflow::DagStatus::success();
    }));
    pipeline.addTask<FnTask>({left, right}, "join", FnTask::Fn([](dagflow::RunContext& ctx) {
        *ctx.param<int>("total") = *ctx.param<int>("left") + *ctx.param<int>("right");
        return dagflow::DagStatus::success();
    }));

    const dagflow::DagStatus status = pipeline.execute(dagflow::ScheduleMode::Wave);
    const dagflow::DagReport report = pipeline.lastReport();
    const int total = *pipeline.params().find<int>("total");
    const bool ok = status.isOK() && total == 171 && report.completed == 4 &&
                    report.maxParallelism == 2;

    std::cout << "status=" << status.code() << " total=" << total
              << " started=" << report.started << " completed=" << report.completed
              << " maxParallelism=" << report.maxParallelism << " ok=" << (ok ? 1 : 0) << "\n";
    return ok ? 0 : 1;
}
