#pragma once

#include "dagflow/DagStatus.h"

namespace dagflow {

class RunContext;

// 任务最小契约：只定义行为，不含任何数据或调度状态。
class IDagTask {
public:
    virtual ~IDagTask() = default;

    virtual DagStatus run(RunContext& ctx) = 0;

    // 每次 execute() 前后各调用一次，默认空实现。
    virtual void setup() {}
    virtual void teardown() {}
};

}  // namespace dagflow
