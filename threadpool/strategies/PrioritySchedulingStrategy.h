#pragma once

#include <cstddef>

#include "base/queue/TPriorityQueue.h"
#include "threadpool/ISchedulingStrategy.h"

// 优先队列：按 MyTask 的优先级（数值小者高）+ 截止时间出队。
class PrioritySchedulingStrategy final : public ISchedulingStrategy {
public:
    PrioritySchedulingStrategy() = default;
    explicit PrioritySchedulingStrategy(std::size_t) {}

    void Push(TaskPtr task) override;
    bool Pop(TaskPtr& out, int timeoutMs) override;
    std::size_t Size() const override;
    bool Empty() const override;
    void Clear() override;
    void Stop() override;

private:
    struct TaskLess {
        bool operator()(const TaskPtr& a, const TaskPtr& b) const {
            if (!a) return b != nullptr;
            if (!b) return false;
            return *a < *b;
        }
    };
    TPriorityQueue<TaskPtr, TaskLess> m_queue;
};
