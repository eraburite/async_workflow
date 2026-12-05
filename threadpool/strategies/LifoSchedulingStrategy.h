#pragma once

#include <cstddef>

#include "base/queue/ThreadSafeDeQueue.h"
#include "threadpool/ISchedulingStrategy.h"

// LIFO：从队尾取，短任务降低尾延迟。
class LifoSchedulingStrategy final : public ISchedulingStrategy {
public:
    LifoSchedulingStrategy() = default;
    explicit LifoSchedulingStrategy(std::size_t) {}

    void Push(TaskPtr task) override;
    bool Pop(TaskPtr& out, int timeoutMs) override;
    std::size_t Size() const override;
    bool Empty() const override;
    void Clear() override;
    void Stop() override;

private:
    ThreadSafeDeQueue<TaskPtr> m_queue;
};
