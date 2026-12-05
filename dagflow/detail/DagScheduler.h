#pragma once

#include <cstddef>
#include <vector>

#include "dagflow/DagStatus.h"
#include "dagflow/ScheduleMode.h"

namespace dagflow {

class DagTask;
class RunContext;

namespace detail {

// 唯一的调度执行器（无状态静态方法）。调度状态全部存于每次运行的临时表。
class DagScheduler {
public:
    // tasks 为完整任务集（不是仅入口）；内部据 predecessors 建后继索引并校验注册。
    static DagStatus schedule(const std::vector<DagTask*>& tasks, RunContext& ctx,
                              ScheduleMode mode);

    // 单节点统一执行包装：复用拦截器/计时/异常隔离/超时分流，不做依赖校验。
    // 供 ChoiceTask/PredicateTask/SomeTask 等组构件走同一条执行路径。
    static DagStatus scheduleNode(DagTask* task, RunContext& ctx);
};

}  // namespace detail
}  // namespace dagflow
