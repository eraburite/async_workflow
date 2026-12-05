#include "threadpool/strategies/LeastLoadStrategy.h"

#include <algorithm>

#include "threadpool/ThreadPoolConfig.h"

void LeastLoadStrategy::UpdateCandidates(const std::vector<int>& indices) {
    std::lock_guard<std::mutex> lock(m_mutex);
    m_candidates = indices;
    for (int index : indices) {
        m_pending.try_emplace(index, 0);
    }
}

void LeastLoadStrategy::ShufflePriority(int index) {
    std::lock_guard<std::mutex> lock(m_mutex);
    auto it = std::find(m_candidates.begin(), m_candidates.end(), index);
    if (it != m_candidates.end() && it != m_candidates.begin()) {
        std::rotate(m_candidates.begin(), it, it + 1);
    }
}

void LeastLoadStrategy::SetPendingCount(int index, std::size_t count) {
    std::lock_guard<std::mutex> lock(m_mutex);
    m_pending[index] = count;
}

std::size_t LeastLoadStrategy::PendingCount(int index) const {
    std::lock_guard<std::mutex> lock(m_mutex);
    auto it = m_pending.find(index);
    return it == m_pending.end() ? 0 : it->second;
}

int LeastLoadStrategy::GetTargetIndex(const std::string&, const ThreadPoolContext& ctx) {
    std::lock_guard<std::mutex> lock(m_mutex);
    if (m_candidates.empty()) {
        return -1;
    }
    auto loadOf = [&](int candidate) -> std::size_t {
        if (candidate >= 0 && static_cast<std::size_t>(candidate) < ctx.threadBacklogs.size()) {
            return ctx.threadBacklogs[static_cast<std::size_t>(candidate)];
        }
        return m_pending[candidate];
    };
    int best = m_candidates.front();
    std::size_t bestLoad = loadOf(best);
    for (std::size_t i = 1; i < m_candidates.size(); ++i) {
        const int candidate = m_candidates[i];
        const std::size_t load = loadOf(candidate);
        if (load < bestLoad) {
            best = candidate;
            bestLoad = load;
        }
    }
    return best;
}
