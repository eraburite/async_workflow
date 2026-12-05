#include "dagflow/nodes/TaskGroup.h"

#include "dagflow/RunContext.h"
#include "dagflow/detail/DagScheduler.h"

namespace dagflow {

DagStatus TaskGroup::run(RunContext& ctx) {
    return detail::DagScheduler::schedule(childTasks(), ctx, m_mode);
}

void TaskGroup::setup() {
    for (const auto& child : m_children) {
        if (child != nullptr) {
            child->setup();
        }
    }
}

void TaskGroup::teardown() {
    for (auto it = m_children.rbegin(); it != m_children.rend(); ++it) {
        if (*it != nullptr) {
            (*it)->teardown();
        }
    }
}

}  // namespace dagflow
