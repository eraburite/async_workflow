#pragma once

#include <future>
#include <mutex>
#include <utility>
#include <vector>

#include "dagflow/DagTask.h"
#include "dagflow/RunContext.h"

namespace dagflow {

// 栅栏：把图外异步 future 汇聚成 DAG 中的一个同步节点。
class BarrierTask : public DagTask {
public:
    ~BarrierTask() override = default;

    void attach(std::future<DagStatus> future) {
        std::lock_guard<std::mutex> lock(m_mutex);
        m_futures.push_back(std::move(future));
    }

    // func() 的返回值忽略、恒计成功；只有抛出的异常经 future 传播。
    template <class F>
    void attachAsync(RunContext& ctx, F&& func) {
        attach(ctx.submitAsync([fn = std::forward<F>(func)]() mutable -> DagStatus {
            fn();
            return DagStatus::success();
        }));
    }

    DagStatus run(RunContext& ctx) override;

private:
    std::mutex m_mutex;
    std::vector<std::future<DagStatus>> m_futures;
};

}  // namespace dagflow
