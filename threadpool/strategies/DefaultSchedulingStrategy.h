#pragma once

#include <cstddef>

#include "base/queue/ThreadSafeDeQueue.h"
#include "threadpool/ISchedulingStrategy.h"

// FIFO：公共队列默认调度。
class DefaultSchedulingStrategy final : public ISchedulingStrategy {
public:
    DefaultSchedulingStrategy() = default;
    explicit DefaultSchedulingStrategy(std::size_t) {}

    void Push(TaskPtr task) override;
    bool Pop(TaskPtr& out, int timeoutMs) override;
    std::size_t Size() const override;
    bool Empty() const override;
    void Clear() override;
    void Stop() override;

private:
    ThreadSafeDeQueue<TaskPtr> m_queue;
};
