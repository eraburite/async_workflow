#pragma once

#include <cstddef>
#include <memory>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include "dagflow/DagTask.h"
#include "dagflow/ScheduleMode.h"

namespace dagflow {

// 子任务容器 + 子 DAG 黑盒调度器。对父图是单节点。
class TaskGroup : public DagTask {
public:
    ~TaskGroup() override = default;

    template <class TTask, class... Args>
    TTask* addChild(std::vector<DagTask*> deps, std::string name, Args&&... args) {
        static_assert(std::is_base_of_v<DagTask, TTask>, "group children must derive from DagTask");
        auto owned = std::make_unique<TTask>(std::forward<Args>(args)...);
        TTask* raw = owned.get();
        raw->setName(std::move(name));
        for (DagTask* dependency : deps) {
            if (dependency != nullptr) {
                raw->addPredecessor(dependency);
            }
        }
        m_children.push_back(std::move(owned));
        return raw;
    }

    std::vector<DagTask*> childTasks() const {
        std::vector<DagTask*> snapshot;
        snapshot.reserve(m_children.size());
        for (const auto& child : m_children) {
            snapshot.push_back(child.get());
        }
        return snapshot;
    }

    std::size_t childCount() const { return m_children.size(); }

    void setScheduleMode(ScheduleMode mode) { m_mode = mode; }
    ScheduleMode scheduleMode() const { return m_mode; }

    DagStatus run(RunContext& ctx) override;

    // 级联到子任务（子任务可为组，天然递归）。
    void setup() override;
    void teardown() override;

protected:
    std::vector<std::unique_ptr<DagTask>> m_children;
    ScheduleMode m_mode = ScheduleMode::Wave;
};

}  // namespace dagflow
