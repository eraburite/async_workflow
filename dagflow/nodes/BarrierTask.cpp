#include "dagflow/nodes/BarrierTask.h"

#include <exception>
#include <utility>
#include <vector>

namespace dagflow {

DagStatus BarrierTask::run(RunContext& ctx) {
    // 清空句柄，允许同一流水线重复执行。
    std::vector<std::future<DagStatus>> pending;
    {
        std::lock_guard<std::mutex> lock(m_mutex);
        pending.swap(m_futures);
    }

    DagStatus status = DagStatus::success();
    for (auto& future : pending) {
        if (!future.valid()) {
            continue;
        }
        DagStatus one;
        try {
            one = future.get();
        } catch (const std::exception& e) {
            one = DagStatus::fail(e.what());
        } catch (...) {
            one = DagStatus::fail("unknown exception from async work");
        }
        if (!one.isOK() && status.isOK()) {
            status = one;  // 首个失败胜出
        }
    }
    return status;
}

}  // namespace dagflow
