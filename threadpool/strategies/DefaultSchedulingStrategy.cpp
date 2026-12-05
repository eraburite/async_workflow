#include "threadpool/strategies/DefaultSchedulingStrategy.h"

void DefaultSchedulingStrategy::Push(TaskPtr task) { m_queue.push_back(std::move(task)); }

bool DefaultSchedulingStrategy::Pop(TaskPtr& out, int timeoutMs) {
    auto task = m_queue.pop_front(timeoutMs);
    if (!task) return false;
    out = std::move(*task);
    return true;
}

std::size_t DefaultSchedulingStrategy::Size() const { return m_queue.size(); }
bool DefaultSchedulingStrategy::Empty() const { return m_queue.empty(); }
void DefaultSchedulingStrategy::Clear() { m_queue.discardAndCount(); }
void DefaultSchedulingStrategy::Stop() { m_queue.stop(); }
