#pragma once

#include <cstddef>

#include "dagflow/nodes/TaskGroup.h"

namespace dagflow {

// 多数组：threshold 个子任务结束即返回，其余继续后台收尾。
class SomeTask : public TaskGroup {
public:
    ~SomeTask() override = default;

    void setThreshold(std::size_t threshold) { m_threshold = threshold; }
    std::size_t threshold() const { return m_threshold; }

    DagStatus run(RunContext& ctx) override;

private:
    std::size_t m_threshold = 1;
};

}  // namespace dagflow
