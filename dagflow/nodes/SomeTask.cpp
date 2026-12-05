#include "dagflow/nodes/SomeTask.h"

#include <algorithm>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <vector>

#include "dagflow/DagStatus.h"
#include "dagflow/RunContext.h"
#include "dagflow/detail/DagScheduler.h"
#include "threadpool/ThreadPool.h"

namespace dagflow {
namespace {

struct SomeProgress {
    std::mutex mutex;
    std::condition_variable cv;
    std::size_t done = 0;
    DagStatus firstFailure = DagStatus::success();
};

}  // namespace

DagStatus SomeTask::run(RunContext& ctx) {
    const std::vector<DagTask*> children = childTasks();
    if (children.empty()) {
        return DagStatus::success();
    }

    const std::size_t threshold =
        std::clamp(m_threshold, std::size_t{1}, children.size());
    auto progress = std::make_shared<SomeProgress>();

    for (DagTask* child : children) {
        // ctx 按值捕获：本函数提前返回后在途子任务依旧安全。
        ctx.submitAsync([child, ctx, progress]() mutable {
            DagStatus status = detail::DagScheduler::scheduleNode(child, ctx);
            {
                std::lock_guard<std::mutex> lock(progress->mutex);
                ++progress->done;
                if (!status.isOK() && progress->firstFailure.isOK()) {
                    progress->firstFailure = status;
                }
            }
            progress->cv.notify_all();
            return status;
        });
    }

    std::unique_lock<std::mutex> lock(progress->mutex);
    progress->cv.wait(lock, [&progress, threshold]() { return progress->done >= threshold; });
    return progress->firstFailure;
}

}  // namespace dagflow
