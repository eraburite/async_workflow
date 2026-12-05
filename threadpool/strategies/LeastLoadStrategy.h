#pragma once

#include <cstddef>
#include <mutex>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "threadpool/IDispatchStrategy.h"

// 选择待处理任务数最少的固定线程。
class LeastLoadStrategy final : public IDispatchStrategy {
public:
    LeastLoadStrategy() = default;
    explicit LeastLoadStrategy(std::vector<int> candidates) { UpdateCandidates(candidates); }
    explicit LeastLoadStrategy(const std::vector<std::size_t>& pendingLoads) {
        std::vector<int> indices;
        for (std::size_t i = 0; i < pendingLoads.size(); ++i) indices.push_back(static_cast<int>(i));
        UpdateCandidates(indices);
        for (std::size_t i = 0; i < pendingLoads.size(); ++i) SetPendingCount(static_cast<int>(i), pendingLoads[i]);
    }
    void UpdateCandidates(const std::vector<std::pair<int, std::size_t>>& candidatesWithLoads) {
        std::vector<int> indices;
        for (const auto& item : candidatesWithLoads) indices.push_back(item.first);
        UpdateCandidates(indices);
        for (const auto& item : candidatesWithLoads) SetPendingCount(item.first, item.second);
    }

    void UpdateCandidates(const std::vector<int>& indices) override;
    void ShufflePriority(int index) override;
    int GetTargetIndex(const std::string& routingKey, const ThreadPoolContext& ctx) override;
    bool NeedsContext() const override { return true; }

    void SetPendingCount(int index, std::size_t count);
    std::size_t PendingCount(int index) const;
    void SetLoad(int index, std::size_t count) { SetPendingCount(index, count); }
    void SetThreadLoad(int index, std::size_t count) { SetPendingCount(index, count); }

private:
    mutable std::mutex m_mutex;
    std::vector<int>   m_candidates;
    std::unordered_map<int, std::size_t> m_pending;
};
