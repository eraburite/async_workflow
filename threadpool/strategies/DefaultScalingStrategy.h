#pragma once

#include "threadpool/IScalingStrategy.h"

class DefaultScalingStrategy final : public IScalingStrategy {
public:
    ScalingAction Evaluate(const ThreadPoolContext& ctx, int threshold) override;
};
