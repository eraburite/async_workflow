#pragma once

#include <atomic>
#include <cstddef>
#include <mutex>
#include <string>
#include <vector>

#include "threadpool/IDispatchStrategy.h"

class RoundRobinStrategy final : public IDispatchStrategy {
public:
    RoundRobinStrategy() = default;
    explicit RoundRobinStrategy(std::vector<int> candidates) : m_candidates(std::move(candidates)) {}

    void UpdateCandidates(const std::vector<int>& indices) override;
    void ShufflePriority(int index) override;
    int GetTargetIndex(const std::string& routingKey, const ThreadPoolContext& ctx) override;
    bool NeedsContext() const override { return false; }

private:
    mutable std::mutex   m_mutex;
    std::vector<int>     m_candidates;
    std::atomic<std::size_t> m_next{0};
};
