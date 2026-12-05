#pragma once

#include <atomic>
#include <cstddef>
#include <functional>

#include "threadpool/IThreadPoolMediator.h"
#include "threadpool/IThreadVisitor.h"
#include "threadpool/detail/LivedThreadBase.h"

// 动态线程：消费公共队列与长耗时辅助队列，按存活调度次数回收。
class VariableThread final : public LivedThreadBase {
public:
    VariableThread(IThreadPoolMediator* mediator, std::size_t index, int lifetime);
    ~VariableThread() override;

    bool CanBeShutdown() const;
    void Start(std::function<void()> onThreadStart, std::function<void()> onThreadStop);
    std::size_t Index() const { return m_index; }
    void ApplyVisitor(IThreadVisitor* visitor);

private:
    void Loop();

    IThreadPoolMediator* m_mediator;
    std::size_t          m_index;
    std::atomic<int>     m_lifeTime;
};
