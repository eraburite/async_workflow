#include "threadpool/strategies/RoundRobinStrategy.h"

#include <algorithm>
#include <utility>

#include "threadpool/ThreadPoolConfig.h"

void RoundRobinStrategy::UpdateCandidates(const std::vector<int>& indices) {
    std::lock_guard<std::mutex> lock(m_mutex);
    m_candidates = indices;
}

void RoundRobinStrategy::ShufflePriority(int index) {
    std::lock_guard<std::mutex> lock(m_mutex);
    auto it = std::find(m_candidates.begin(), m_candidates.end(), index);
    if (it != m_candidates.end() && it != m_candidates.begin()) {
        std::rotate(m_candidates.begin(), it, it + 1);
    }
}

int RoundRobinStrategy::GetTargetIndex(const std::string&, const ThreadPoolContext&) {
    std::vector<int> snapshot;
    {
        std::lock_guard<std::mutex> lock(m_mutex);
        snapshot = m_candidates;
    }
    if (snapshot.empty()) {
        return -1;
    }
    return snapshot[m_next.fetch_add(1, std::memory_order_relaxed) % snapshot.size()];
}
