// DagFlow: Graphviz DOT export with TimingRecorder performance annotations.

#include <chrono>
#include <functional>
#include <iostream>
#include <sstream>
#include <string>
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

bool Contains(const std::string& text, const std::string& part) {
    return text.find(part) != std::string::npos;
}

}  // namespace

int main() {
    ThreadPoolConfig cfg;
    cfg.MinThreadCount(2).MaxThreadCount(2).EnableMonitor(false);
    dagflow::TimingRecorder recorder;
    dagflow::DagPipeline pipeline(cfg);
    pipeline.addInterceptor(recorder.interceptor());

    auto* group = pipeline.addTask<dagflow::TaskGroup>({}, "feature_group");
    group->addChild<FnTask>({}, "child_alpha", FnTask::Fn([](dagflow::RunContext&) {
        std::this_thread::sleep_for(std::chrono::milliseconds(3));
        return dagflow::DagStatus::success();
    }));
    group->addChild<FnTask>({}, "child_beta", FnTask::Fn([](dagflow::RunContext&) {
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
        return dagflow::DagStatus::success();
    }));

    auto* slow = pipeline.addTask<FnTask>({}, "slow node", FnTask::Fn([](dagflow::RunContext&) {
        std::this_thread::sleep_for(std::chrono::milliseconds(4));
        return dagflow::DagStatus::success();
    }));
    slow->setTimeout(1000, dagflow::TimeoutStrategy::HoldByPipeline);
    pipeline.addTask<FnTask>({group, slow}, "final join", FnTask::Fn([](dagflow::RunContext&) {
        return dagflow::DagStatus::success();
    }));

    const dagflow::DagStatus status = pipeline.execute();
    const dagflow::PerfMap perf = recorder.snapshot();

    std::stringstream annotated;
    dagflow::DagDump::toDot(pipeline.tasks(), annotated, &perf);
    std::stringstream plain;
    pipeline.dump(plain);
    const std::string dot = annotated.str();
    const std::string raw = plain.str();

    const bool ok = status.isOK() && perf.size() == 5 &&
                    Contains(dot, "digraph DagFlow") && Contains(dot, "subgraph cluster_") &&
                    Contains(dot, "avg ") && Contains(dot, "timeout=1000ms") &&
                    Contains(raw, "digraph DagFlow") && !Contains(raw, "avg ");

    std::cout << "plainBytes=" << raw.size() << " annotatedBytes=" << dot.size()
              << " perfNodes=" << perf.size() << " hasCluster="
              << (Contains(dot, "subgraph cluster_") ? 1 : 0) << " hasPerfLabel="
              << (Contains(dot, "avg ") ? 1 : 0) << " ok=" << (ok ? 1 : 0) << "\n";
    return ok ? 0 : 1;
}
