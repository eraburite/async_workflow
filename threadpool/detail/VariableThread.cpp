#include "threadpool/detail/VariableThread.h"

#include <chrono>

#include "base/Log.h"

namespace {

using Clock = std::chrono::steady_clock;

uint64_t ToUs(Clock::duration duration) {
    return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(duration).count());
}

}  // namespace

VariableThread::VariableThread(IThreadPoolMediator* mediator, std::size_t index, int lifetime)
    : LivedThreadBase("tp-variable-" + std::to_string(index)),
      m_mediator(mediator),
      m_index(index),
      m_lifeTime(lifetime > 0 ? lifetime : 1) {}

VariableThread::~VariableThread() {
    RequestStop();
    Join();
}

bool VariableThread::CanBeShutdown() const {
    return m_lifeTime.load() <= 0 || IsStopping();
}

void VariableThread::Start(std::function<void()> onThreadStart, std::function<void()> onThreadStop) {
    Setup([this, onThreadStart = std::move(onThreadStart), onThreadStop = std::move(onThreadStop)] {
        if (onThreadStart) onThreadStart();
        Loop();
        if (onThreadStop) onThreadStop();
    });
}

void VariableThread::ApplyVisitor(IThreadVisitor* visitor) {
    if (visitor) {
        visitor->VisitorVariableThread(m_index, NativeHandle());
    }
}

void VariableThread::Loop() {
    while (!m_mediator->IsStopping() && !CanBeShutdown()) {
        tpdetail::MyTask::Ptr task;
        if (!m_mediator->GetSecondaryQueueTask(task, 0)) {
            m_mediator->GetPrimaryQueueTask(task, 1);
        }
        m_lifeTime.fetch_sub(1, std::memory_order_relaxed);
        if (!task) {
            continue;
        }
        const auto enqueueTime = task->EnqueueTime();
        m_mediator->OnTaskStarted();
        const auto start = Clock::now();
        task->Execute();
        const auto end = Clock::now();
        m_mediator->OnTaskFinished(task, ToUs(end - start),
                                   enqueueTime < start ? ToUs(start - enqueueTime) : 0);
    }
}
