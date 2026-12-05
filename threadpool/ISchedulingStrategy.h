#pragma once

#include <cstddef>

#include "threadpool/detail/MyTask.h"

// 公共队列调度策略；timeoutMs < 0 阻塞、== 0 非阻塞、> 0 限时。
class ISchedulingStrategy {
public:
    using TaskPtr = tpdetail::MyTask::Ptr;

    virtual ~ISchedulingStrategy() = default;

    virtual void Push(TaskPtr task) = 0;
    virtual bool Pop(TaskPtr& out, int timeoutMs) = 0;
    virtual std::size_t Size() const = 0;
    virtual bool Empty() const = 0;
    virtual void Clear() = 0;
    virtual void Stop() = 0;

    bool Pop(TaskPtr& out) { return Pop(out, -1); }
};
