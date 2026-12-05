#include "threadpool/strategies/RingBufferSchedulingStrategy.h"

RingBufferSchedulingStrategy::RingBufferSchedulingStrategy(std::size_t capacity) : m_queue(capacity) {
    // 被覆盖的任务必须让等待方 future 收到取消异常，不能永久阻塞。
    m_queue.setDiscardHandler([](const TaskPtr& task) {
        tpdetail::MyTask::CancelAndNotify(task);
    });
}

void RingBufferSchedulingStrategy::Push(TaskPtr task) { m_queue.push_or_replace(std::move(task)); }

bool RingBufferSchedulingStrategy::Pop(TaskPtr& out, int timeoutMs) {
    auto task = m_queue.pop(timeoutMs);
    if (!task) return false;
    out = std::move(*task);
    return true;
}

std::size_t RingBufferSchedulingStrategy::Size() const { return m_queue.size(); }
bool RingBufferSchedulingStrategy::Empty() const { return m_queue.empty(); }
void RingBufferSchedulingStrategy::Clear() { m_queue.clear(); }
void RingBufferSchedulingStrategy::Stop() { m_queue.stop(); }
