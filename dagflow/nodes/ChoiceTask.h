#pragma once

#include <cstddef>

#include "dagflow/nodes/TaskGroup.h"

namespace dagflow {

// 互斥单选分支：select 越界时全部跳过（计入 skipped 并返回成功）。
class ChoiceTask : public TaskGroup {
public:
    ~ChoiceTask() override = default;

    virtual std::size_t select(const RunContext& ctx, std::size_t childCount) const = 0;

    DagStatus run(RunContext& ctx) override;
};

}  // namespace dagflow
