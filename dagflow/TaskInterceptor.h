#pragma once

#include <functional>

namespace dagflow {

class DagTask;
class DagStatus;

// 横切钩子：两个可空的函数对象，由 DagScheduler::executeTask 统一调用。
struct TaskInterceptor {
    std::function<void(const DagTask&)> beforeRun;
    std::function<void(const DagTask&, const DagStatus&)> afterRun;
};

}  // namespace dagflow
