#include "threadpool/strategies/LifoSchedulingStrategy.h"

void LifoSchedulingStrategy::Push(TaskPtr task) { m_queue.push_back(std::move(task)); }

bool LifoSchedulingStrategy::Pop(TaskPtr& out, int timeoutMs) {
    auto task = m_queue.pop_back(timeoutMs);
    if (!task) return false;
    out = std::move(*task);
    return true;
}

std::size_t LifoSchedulingStrategy::Size() const { return m_queue.size(); }
bool LifoSchedulingStrategy::Empty() const { return m_queue.empty(); }
void LifoSchedulingStrategy::Clear() { m_queue.discardAndCount(); }
void LifoSchedulingStrategy::Stop() { m_queue.stop(); }
