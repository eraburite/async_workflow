#include "threadpool/strategies/HashStripingStrategy.h"

#include <algorithm>
#include <utility>

#include "threadpool/ThreadPoolConfig.h"

void HashStripingStrategy::UpdateCandidates(const std::vector<int>& indices) {
    std::lock_guard<std::mutex> lock(m_mutex);
    m_candidates = indices;
}

void HashStripingStrategy::ShufflePriority(int index) {
    std::lock_guard<std::mutex> lock(m_mutex);
    auto it = std::find(m_candidates.begin(), m_candidates.end(), index);
    if (it != m_candidates.end() && it != m_candidates.begin()) {
        std::rotate(m_candidates.begin(), it, it + 1);
    }
}

int HashStripingStrategy::GetTargetIndex(const std::string& routingKey, const ThreadPoolContext&) {
    std::lock_guard<std::mutex> lock(m_mutex);
    if (m_candidates.empty()) {
        return -1;
    }
    const std::size_t hash = std::hash<std::string>{}(routingKey);
    return m_candidates[hash % m_candidates.size()];
}
