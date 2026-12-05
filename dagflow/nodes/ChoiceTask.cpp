#include "dagflow/nodes/ChoiceTask.h"

#include <utility>
#include <vector>

#include "dagflow/RunContext.h"
#include "dagflow/detail/DagScheduler.h"

namespace dagflow {

DagStatus ChoiceTask::run(RunContext& ctx) {
    const std::vector<DagTask*> children = childTasks();
    const std::size_t chosen = select(ctx, children.size());
    if (chosen >= children.size()) {
        for (std::size_t i = 0; i < children.size(); ++i) {
            ctx.counters()->skip();
        }
        return DagStatus::success();
    }
    // 复用统一执行包装（拦截器/计时/异常隔离/超时分流），不重复调用 setup/teardown。
    return detail::DagScheduler::scheduleNode(children[chosen], ctx);
}

}  // namespace dagflow
