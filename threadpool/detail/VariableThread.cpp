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
    // eStopped 必须纳入：ExecuteShrinkage 调 RequestStop 后线程退出置 eStopped，
    // 若不判 IsDead()，该动态线程永远留在 m_variableThreads 成为僵尸、虚高线程数。
    return m_lifeTime.load() <= 0 || IsStopping() || IsDead();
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
        NoteLoopIteration();
        tpdetail::MyTask::Ptr task;
        // 公共任务优先：先非阻塞取公共队列，空闲再限时等辅助队列（保留空闲退避）。
        // 辅助队列当前无写入方，属预留接缝。
        SetActivity(WorkerActivity::eTakeCommon);
        if (!m_mediator->GetPrimaryQueueTask(task, 0)) {
            SetActivity(WorkerActivity::eSharedPop);
            const auto waitStart = Clock::now();
            m_mediator->GetSecondaryQueueTask(task, 1);
            NoteIdle(ToUs(Clock::now() - waitStart));
        }
        m_lifeTime.fetch_sub(1, std::memory_order_relaxed);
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
