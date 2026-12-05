#include "threadpool/strategies/PrioritySchedulingStrategy.h"

void PrioritySchedulingStrategy::Push(TaskPtr task) { m_queue.push(std::move(task)); }

bool PrioritySchedulingStrategy::Pop(TaskPtr& out, int timeoutMs) {
    auto task = m_queue.pop(timeoutMs);
    if (!task) return false;
    out = std::move(*task);
    return true;
}

std::size_t PrioritySchedulingStrategy::Size() const { return m_queue.size(); }
bool PrioritySchedulingStrategy::Empty() const { return m_queue.empty(); }
void PrioritySchedulingStrategy::Clear() { m_queue.clear(); }
void PrioritySchedulingStrategy::Stop() { m_queue.stop(); }
