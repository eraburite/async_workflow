#pragma once

#include <atomic>
#include <cstddef>
#include <functional>
#include <memory>
#include <vector>

#include "base/TSynchronize.h"
#include "base/queue/ThreadSafeDeQueue.h"
#include "threadpool/IThreadPoolMediator.h"
#include "threadpool/IThreadVisitor.h"
#include "threadpool/detail/LivedThreadBase.h"

class StableThread final : public LivedThreadBase,
                           public IThreadPeer,
                           public std::enable_shared_from_this<StableThread> {
public:
    struct Config {
        std::size_t index = 0;
        std::size_t privateQueueNum = 1;
        std::size_t queueSize = 1024;
        std::size_t taskStealRange = 3;
        int         waitTimeoutMs = 5;
        std::size_t idleCycleThreshold = 0;
    };

    StableThread(IThreadPoolMediator* mediator, Config config);
    ~StableThread() override;

    void CommitTask(tpdetail::MyTask::Ptr task);

    // 关停私有队列：置 stopped 并唤醒，使限时/无限等待确定性退出。
    // 只 Wake() 不 stop() 时等待谓词恒 false，只能靠超时兜底，偶发永久挂起。
    void StopQueue();

    // 启动包裹线程钩子；丢弃全部排队任务并通知等待方。
    void Start(std::function<void()> onThreadStart, std::function<void()> onThreadStop);
    std::size_t DiscardAndNotify();

    bool TryStealTask(tpdetail::MyTask::Ptr& out) override;
    std::size_t PendingCount() const override;
    void Wake() override;

    std::size_t Index() const { return m_config.index; }
    void ApplyVisitor(IThreadVisitor* visitor);

private:
    void Loop();
    bool TakeOwnTask(tpdetail::MyTask::Ptr& out);
    bool StealTask(tpdetail::MyTask::Ptr& out);

    using TaskQueue = ThreadSafeDeQueue<tpdetail::MyTask::Ptr, TSpinLock>;

    IThreadPoolMediator* m_mediator;
    Config               m_config;
    std::vector<TaskQueue> m_privateQueues;
    std::atomic<std::size_t> m_nextQueue{0};
};
