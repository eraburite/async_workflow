#include "threadpool/strategies/DefaultScalingStrategy.h"

#include "threadpool/ThreadPoolConfig.h"

ScalingAction DefaultScalingStrategy::Evaluate(const ThreadPoolContext& ctx, int threshold) {
    const std::size_t backlog = ctx.publicQueueBacklog + ctx.privateQueueBacklog;
    const bool overloaded = backlog > static_cast<std::size_t>(threshold > 0 ? threshold : 0) ||
                            ctx.activeThreads >= ctx.threadCount;
    if (overloaded && ctx.variableThreadCount < ctx.maxThreadCount &&
        ctx.threadCount < ctx.maxThreadCount) {
        return ScalingAction::eExpand;
    }
    if (ctx.activeThreads == 0 && backlog == 0 && ctx.threadCount > ctx.minThreadCount) {
        return ScalingAction::eShrink;
    }
    return ScalingAction::eNone;
}
