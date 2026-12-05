#pragma once

#include <string>
#include <vector>

struct ThreadPoolContext;

// 路由键 → 固定线程下标；返回 -1 表示落公共队列。
class IDispatchStrategy {
public:
    virtual ~IDispatchStrategy() = default;

    virtual void UpdateCandidates(const std::vector<int>& indices) = 0;
    virtual void ShufflePriority(int index) = 0;
    virtual int GetTargetIndex(const std::string& routingKey, const ThreadPoolContext& ctx) = 0;

    // false 时热路径跳过快照构建。
    virtual bool NeedsContext() const = 0;
};
