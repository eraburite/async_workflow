#pragma once

#include <cstddef>

namespace dagflow {

// 周期后台任务的抽象契约；机制由 PeriodicJob 提供。
class IPeriodicJob {
public:
    virtual ~IPeriodicJob() = default;

    virtual void tick() = 0;
    virtual bool running() const = 0;
    virtual std::size_t tickCount() const = 0;
};

}  // namespace dagflow
