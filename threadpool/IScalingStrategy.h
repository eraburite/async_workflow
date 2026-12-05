#pragma once

struct ThreadPoolContext;

enum class ScalingAction {
    eNone,
    eExpand,
    eShrink
};

class IScalingStrategy {
public:
    virtual ~IScalingStrategy() = default;
    virtual ScalingAction Evaluate(const ThreadPoolContext& ctx, int threshold) = 0;
};
