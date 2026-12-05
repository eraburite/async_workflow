#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>

#include "threadpool/detail/MyTask.h"

// 线程之间的弱引用同伴：仅暴露窃取所需能力，避免 shared_ptr 引用环。
class IThreadPeer {
public:
    virtual ~IThreadPeer() = default;
    virtual bool TryStealTask(tpdetail::MyTask::Ptr& out) = 0;
    virtual std::size_t PendingCount() const = 0;
    virtual void Wake() = 0;
};

// 工作线程 ↔ 线程池中介。
class IThreadPoolMediator {
public:
    using TaskPtr = tpdetail::MyTask::Ptr;

    virtual ~IThreadPoolMediator() = default;

    virtual std::size_t GetThreadPeerCount() const = 0;
    virtual std::weak_ptr<IThreadPeer> GetThreadPeerById(std::size_t index) = 0;

    virtual bool GetPrimaryQueueTask(TaskPtr& out, int timeoutMs) = 0;
    virtual bool GetSecondaryQueueTask(TaskPtr& out, int timeoutMs) = 0;
    virtual void NotifyPrimaryQueueChanged() = 0;

    virtual void OnTaskStarted() = 0;
    virtual void OnTaskFinished(const TaskPtr& task, uint64_t execUs, uint64_t waitUs) = 0;
    virtual bool IsStopping() const = 0;
};
