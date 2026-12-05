#pragma once

#include <functional>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "dagflow/DagTask.h"
#include "dagflow/nodes/TaskGroup.h"

namespace dagflow {

// 多路条件谓词组：谓词按子任务对象登记，未登记谓词的子任务默认命中。
class PredicateTask : public TaskGroup {
public:
    using Predicate = std::function<bool(const RunContext&)>;

    ~PredicateTask() override = default;

    template <class TTask, class... Args>
    TTask* addMatched(Predicate predicate, std::vector<DagTask*> deps, std::string name,
                      Args&&... args) {
        TTask* child =
            addChild<TTask>(std::move(deps), std::move(name), std::forward<Args>(args)...);
        m_predicates[child] = std::move(predicate);
        return child;
    }

    void setSequential(bool sequential) { m_sequential = sequential; }
    bool sequential() const { return m_sequential; }

    DagStatus run(RunContext& ctx) override;

private:
    std::unordered_map<DagTask*, Predicate> m_predicates;
    bool m_sequential = false;
};

}  // namespace dagflow
