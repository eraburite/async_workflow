#include "threadpool/detail/StableThread.h"

#include <chrono>

#include "base/Log.h"

namespace {

using Clock = std::chrono::steady_clock;

uint64_t ToUs(Clock::duration duration) {
    return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(duration).count());
}

}  // namespace

StableThread::StableThread(IThreadPoolMediator* mediator, Config config)
    : LivedThreadBase("tp-stable-" + std::to_string(config.index)),
      m_mediator(mediator),
      m_config(config),
      m_privateQueues(config.privateQueueNum == 0 ? 1 : config.privateQueueNum) {}

StableThread::~StableThread() {
    RequestStop();
    Wake();
    Join();
}

void StableThread::CommitTask(tpdetail::MyTask::Ptr task) {
    if (!task) return;
    const std::size_t index = m_nextQueue.fetch_add(1, std::memory_order_relaxed) % m_privateQueues.size();
    m_privateQueues[index].push_back(std::move(task));
    Wake();
}

void StableThread::Start(std::function<void()> onThreadStart, std::function<void()> onThreadStop) {
    Setup([this, onThreadStart = std::move(onThreadStart), onThreadStop = std::move(onThreadStop)] {
        if (onThreadStart) onThreadStart();
        Loop();
        if (onThreadStop) onThreadStop();
    });
}

std::size_t StableThread::DiscardAndNotify() {
    std::size_t count = 0;
    for (auto& queue : m_privateQueues) {
        tpdetail::MyTask::Ptr task;
        while (queue.try_pop_front(task)) {
            tpdetail::MyTask::CancelAndNotify(task);
            ++count;
        }
    }
    return count;
}

bool StableThread::TryStealTask(tpdetail::MyTask::Ptr& out) {
    for (auto& queue : m_privateQueues) {
        if (queue.try_pop_back(out)) {
            return true;
        }
    }
    return false;
}

std::size_t StableThread::PendingCount() const {
    std::size_t total = 0;
    for (const auto& queue : m_privateQueues) {
        total += queue.size();
    }
    return total;
}

void StableThread::Wake() {
    for (auto& queue : m_privateQueues) {
        queue.notifyAll();
    }
}

void StableThread::StopQueue() {
    for (auto& queue : m_privateQueues) {
        queue.stop();
    }
}

bool StableThread::TakeOwnTask(tpdetail::MyTask::Ptr& out) {
    for (auto& queue : m_privateQueues) {
        if (queue.try_pop_front(out)) {
            return true;
        }
    }
    return false;
}

bool StableThread::StealTask(tpdetail::MyTask::Ptr& out) {
    if (m_config.taskStealRange == 0) {
        return false;
    }
    const std::size_t count = m_mediator->GetThreadPeerCount();
    if (count <= 1) {
        return false;
    }
    for (std::size_t step = 1; step <= m_config.taskStealRange && step < count; ++step) {
        const std::size_t index = (m_config.index + step) % count;
        auto peer = m_mediator->GetThreadPeerById(index).lock();
        if (peer && peer.get() != this && peer->TryStealTask(out)) {
            return true;
        }
    }
    return false;
}

void StableThread::ApplyVisitor(IThreadVisitor* visitor) {
    if (visitor) {
        visitor->VisitorStableThread(m_config.index, NativeHandle());
    }
}

void StableThread::Loop() {
    while (!m_mediator->IsStopping()) {
        NoteLoopIteration();
        tpdetail::MyTask::Ptr task;
        SetActivity(WorkerActivity::eTakeOwn);
        if (!TakeOwnTask(task)) {
            SetActivity(WorkerActivity::eTakeCommon);
            m_mediator->GetPrimaryQueueTask(task, 0);
        }
        if (!task) {
            SetActivity(WorkerActivity::eSteal);
            StealTask(task);
        }
        if (!task) {
            // 单一有限等待即可：CommitTask/公共队列 Push 都会 Wake 全部私有队列。
            SetActivity(WorkerActivity::eWait);
            const auto waitStart = Clock::now();
            auto waited = m_privateQueues[0].pop_front(m_config.waitTimeoutMs);
            NoteIdle(ToUs(Clock::now() - waitStart));
            if (waited) {
                task = std::move(*waited);
            }
        }
        if (!task) {
            continue;
        }

        SetActivity(WorkerActivity::eExecute);
        const auto enqueueTime = task->EnqueueTime();
        m_mediator->OnTaskStarted();
        const auto start = Clock::now();
        task->Execute();
        const auto end = Clock::now();
        m_mediator->OnTaskFinished(task, ToUs(end - start),
                                   enqueueTime < start ? ToUs(start - enqueueTime) : 0);
        NoteTaskExecuted();
    }
    SetActivity(WorkerActivity::eExit);
}
