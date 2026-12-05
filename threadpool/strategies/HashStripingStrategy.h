#pragma once

#include <cstddef>
#include <functional>
#include <mutex>
#include <string>
#include <vector>

#include "threadpool/IDispatchStrategy.h"

// 同一路由键稳定落到同一固定线程，适合缓存局部性。
class HashStripingStrategy final : public IDispatchStrategy {
public:
    HashStripingStrategy() = default;
    explicit HashStripingStrategy(std::vector<int> candidates) : m_candidates(std::move(candidates)) {}

    void UpdateCandidates(const std::vector<int>& indices) override;
    void ShufflePriority(int index) override;
    int GetTargetIndex(const std::string& routingKey, const ThreadPoolContext& ctx) override;
    bool NeedsContext() const override { return false; }

private:
    mutable std::mutex m_mutex;
    std::vector<int>   m_candidates;
};
