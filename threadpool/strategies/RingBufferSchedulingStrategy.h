#pragma once

#include <cstddef>

#include "base/queue/TRingBufferQueue.h"
#include "threadpool/ISchedulingStrategy.h"

// 环形缓冲：满时 push_or_replace —— 调度语义上丢最旧、保最新。
class RingBufferSchedulingStrategy final : public ISchedulingStrategy {
public:
    explicit RingBufferSchedulingStrategy(std::size_t capacity = 1024);

    void Push(TaskPtr task) override;
    bool Pop(TaskPtr& out, int timeoutMs) override;
    std::size_t Size() const override;
    bool Empty() const override;
    void Clear() override;
    void Stop() override;

private:
    TRingBufferQueue<TaskPtr> m_queue;
};
