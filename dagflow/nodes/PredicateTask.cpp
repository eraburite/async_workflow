#include "dagflow/nodes/PredicateTask.h"

#include <vector>

#include "dagflow/RunContext.h"
#include "dagflow/detail/DagScheduler.h"

namespace dagflow {

DagStatus PredicateTask::run(RunContext& ctx) {
    const std::vector<DagTask*> children = childTasks();
    std::vector<DagTask*> matched;
    matched.reserve(children.size());

    for (DagTask* child : children) {
        auto found = m_predicates.find(child);
        bool hit = true;
        if (found != m_predicates.end() && found->second) {
            hit = found->second(ctx);
        }
        if (hit) {
            matched.push_back(child);
        } else {
            ctx.counters()->skip();
        }
    }

    if (matched.empty()) {
        return DagStatus::success();
    }

    if (m_sequential) {
        for (DagTask* child : matched) {
            DagStatus status = detail::DagScheduler::scheduleNode(child, ctx);
            if (!status.isOK()) {
                return status;
            }
        }
        return DagStatus::success();
    }

    return detail::DagScheduler::schedule(matched, ctx, m_mode);
}

}  // namespace dagflow
