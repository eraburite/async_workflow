#include "threadpool/ThreadPool.h"

#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <list>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <thread>
#include <vector>

#include "base/Log.h"
#include "base/queue/ThreadSafeDeQueue.h"
#include "threadpool/IThreadPoolMediator.h"
#include "threadpool/detail/LivedThreadBase.h"
#include "threadpool/detail/StableThread.h"
#include "threadpool/detail/VariableThread.h"
#include "threadpool/strategies/DefaultScalingStrategy.h"
#include "threadpool/strategies/DefaultSchedulingStrategy.h"
#include "threadpool/strategies/HashStripingStrategy.h"
#include "threadpool/strategies/LeastLoadStrategy.h"
#include "threadpool/strategies/LifoSchedulingStrategy.h"
#include "threadpool/strategies/PrioritySchedulingStrategy.h"
#include "threadpool/strategies/RingBufferSchedulingStrategy.h"
#include "threadpool/strategies/RoundRobinStrategy.h"

namespace {

void UpdateMax(std::atomic<uint64_t>& maximum, uint64_t value) {
    uint64_t current = maximum.load(std::memory_order_relaxed);
    while (current < value &&
           !maximum.compare_exchange_weak(current, value, std::memory_order_relaxed)) {
    }
}

}  // namespace

// ---------------------------------------------------------------------------
// ThreadPool::Impl —— 完整定义只存在于本翻译单元，公开头只有前置声明。
// ---------------------------------------------------------------------------

class ThreadPool::Impl final : public IThreadPoolMediator {
public:
    using TaskPtr = tpdetail::MyTask::Ptr;

    Impl(ThreadPoolConfig cfg, std::function<void()> onThreadStart,
         std::function<void()> onThreadStop);
    ~Impl() override;

    void Initialize();
    void Finalize(ThreadPoolShutdownMode mode);
    ThreadPoolShutdownMode ConfiguredShutdownMode() const { return m_config.ShutdownMode(); }

    void EnqueueTask(std::function<bool(tpdetail::MyTask*)> callable,
                     tpdetail::MyTask::ExceptionHandler handler, const std::string& routingKey,
                     int priority, std::chrono::milliseconds timeout);

    void Flush();
    void Shutdown(ThreadPoolShutdownMode mode);
    void ForeachThread(const std::function<void(std::size_t)>& visitor);
    void ForeachThread(const std::function<void(std::size_t, tpaffinity::NativeHandle)>& visitor);
    void ForeachThread(IThreadVisitor& visitor);
    ThreadPoolStatistics GetStatistics() const;
    void SetStatisticsCallback(std::function<void(const ThreadPoolStatistics&)> callback);
    std::vector<WorkerSnapshot> ThreadStates() const;

    // IThreadPoolMediator
    std::size_t GetThreadPeerCount() const override;
    std::weak_ptr<IThreadPeer> GetThreadPeerById(std::size_t index) override;
    bool GetPrimaryQueueTask(TaskPtr& out, int timeoutMs) override;
    bool GetSecondaryQueueTask(TaskPtr& out, int timeoutMs) override;
    void NotifyPrimaryQueueChanged() override;
    void OnTaskStarted() override;
    void OnTaskFinished(const TaskPtr& task, uint64_t execUs, uint64_t waitUs) override;
    bool IsStopping() const override { return m_stopping.load(); }

private:
    ThreadPoolContext BuildContext() const;
    std::size_t PendingTasks() const;
    std::size_t CancelQueuedTasks();
    void MonitorLoop();
    void ExecuteExpansion();
    void ExecuteShrinkage();
    void ReclaimVariableThreads();
    void ReclaimDeadStableThreads();

    ThreadPoolConfig m_config;
    mutable std::mutex m_threadsMutex;
    std::vector<std::shared_ptr<StableThread>> m_stableThreads;
    std::list<std::shared_ptr<VariableThread>> m_variableThreads;

    std::shared_ptr<IDispatchStrategy>   m_dispatch;
    std::shared_ptr<ISchedulingStrategy> m_primaryQueue;
    std::shared_ptr<IScalingStrategy>    m_scaling;
    ThreadSafeDeQueue<TaskPtr>           m_longQueue;

    std::thread m_monitorThread;
    std::atomic<bool> m_accepting{true};
    std::atomic<bool> m_stopping{false};
    std::atomic<bool> m_monitorStop{false};
    std::atomic<bool> m_shutdownDone{false};

    std::atomic<std::size_t> m_active{0};
    std::atomic<std::size_t> m_submitted{0};
    std::atomic<std::size_t> m_completed{0};
    std::atomic<std::size_t> m_failed{0};
    std::atomic<std::size_t> m_cancelled{0};
    std::atomic<uint64_t>    m_totalExecUs{0};
    std::atomic<uint64_t>    m_totalWaitUs{0};
    std::atomic<uint64_t>    m_maxExecUs{0};
    std::atomic<uint64_t>    m_maxWaitUs{0};

    std::atomic<std::size_t> m_nextVariableIndex{0};
    // 监控线程探针（监控线程非 LivedThreadBase，单独持有并随快照汇报）。
    WorkerProbe m_monitorProbe{"tp-monitor"};
    mutable std::mutex m_monitorMutex;
    std::condition_variable m_monitorCv;
    mutable std::mutex m_stateMutex;
    std::condition_variable m_stateCv;

    std::function<void(const ThreadPoolStatistics&)> m_statisticsCallback;
    std::function<void()> m_onThreadStart;
    std::function<void()> m_onThreadStop;
};

// ---------------------------------------------------------------------------
// ThreadPool facade
// ---------------------------------------------------------------------------

ThreadPool::ThreadPool(ThreadPoolConfig cfg)
    : m_Impl(std::make_unique<Impl>(std::move(cfg), nullptr, nullptr)) {
    m_Impl->Initialize();
}

ThreadPool::ThreadPool(ThreadPoolConfig cfg, std::function<void()> onThreadStart,
                       std::function<void()> onThreadStop)
    : m_Impl(std::make_unique<Impl>(std::move(cfg), std::move(onThreadStart), std::move(onThreadStop))) {
    m_Impl->Initialize();
}

ThreadPool::~ThreadPool() {
    Shutdown();
}

void ThreadPool::Flush() { m_Impl->Flush(); }

void ThreadPool::Shutdown() { m_Impl->Shutdown(m_Impl->ConfiguredShutdownMode()); }

void ThreadPool::Shutdown(ThreadPoolShutdownMode mode) { m_Impl->Shutdown(mode); }

void ThreadPool::ForeachThread(const std::function<void(std::size_t)>& visitor) {
    m_Impl->ForeachThread(visitor);
}

void ThreadPool::ForeachThread(
    const std::function<void(std::size_t, tpaffinity::NativeHandle)>& visitor) {
    m_Impl->ForeachThread(visitor);
}

void ThreadPool::ForeachThread(IThreadVisitor& visitor) { m_Impl->ForeachThread(visitor); }

ThreadPoolStatistics ThreadPool::GetStatistics() const { return m_Impl->GetStatistics(); }

void ThreadPool::SetStatisticsCallback(std::function<void(const ThreadPoolStatistics&)> callback) {
    m_Impl->SetStatisticsCallback(std::move(callback));
}

std::vector<WorkerSnapshot> ThreadPool::ThreadStates() const { return m_Impl->ThreadStates(); }

void ThreadPool::DumpThreadStates(std::ostream& os) const {
    for (const auto& snapshot : ThreadStates()) {
        os << snapshot.Describe() << '\n';
    }
}

void ThreadPool::LogThreadStates(const char* reason) const {
    if (reason != nullptr && *reason != '\0') {
        LOGW("ThreadPool", "=== thread states (%s) ===", reason);
    } else {
        LOGW("ThreadPool", "=== thread states ===");
    }
    for (const auto& snapshot : ThreadStates()) {
        LOGW("ThreadPool", "%s", snapshot.Describe().c_str());
    }
}

void ThreadPool::EnqueueTask(std::function<bool(tpdetail::MyTask*)> callable,
                             tpdetail::MyTask::ExceptionHandler handler,
                             const std::string& routingKey, int priority,
                             std::chrono::milliseconds timeout) {
    m_Impl->EnqueueTask(std::move(callable), std::move(handler), routingKey, priority, timeout);
}

// ---------------------------------------------------------------------------
// ThreadPool::Impl
// ---------------------------------------------------------------------------

ThreadPool::Impl::Impl(ThreadPoolConfig cfg, std::function<void()> onThreadStart,
                       std::function<void()> onThreadStop)
    : m_config(std::move(cfg)),
      m_onThreadStart(std::move(onThreadStart)),
      m_onThreadStop(std::move(onThreadStop)) {}

ThreadPool::Impl::~Impl() {
    Shutdown(m_config.ShutdownMode());
}

void ThreadPool::Impl::Initialize() {
    if (!m_statisticsCallback) {
        m_statisticsCallback = m_config.StatisticsCallback();
    }
    if (!m_dispatch) {
        m_dispatch = std::make_shared<RoundRobinStrategy>();
    }
    if (!m_scaling) {
        m_scaling = std::make_shared<DefaultScalingStrategy>();
    }
    if (!m_primaryQueue) {
        m_primaryQueue = std::make_shared<DefaultSchedulingStrategy>(m_config.QueueSize());
    }

    std::vector<int> indices;
    const std::size_t fixed = m_config.MinThreadCount();
    indices.reserve(fixed);
    for (std::size_t i = 0; i < fixed; ++i) {
        indices.push_back(static_cast<int>(i));
    }
    m_dispatch->UpdateCandidates(indices);

    {
        std::lock_guard<std::mutex> lock(m_threadsMutex);
        for (std::size_t i = 0; i < fixed; ++i) {
            StableThread::Config config;
            config.index = i;
            config.privateQueueNum = m_config.PrivateQueueNum();
            config.queueSize = m_config.QueueSize();
            config.taskStealRange = m_config.TaskStealRange();
            config.waitTimeoutMs = static_cast<int>(m_config.WaitTimeout().count());
            config.idleCycleThreshold = m_config.IdleCycleThreshold();
            m_stableThreads.push_back(std::make_shared<StableThread>(this, config));
        }
        for (auto& thread : m_stableThreads) {
            thread->Start(m_onThreadStart, m_onThreadStop);
        }
    }

    if (m_config.EnableMonitor()) {
        m_monitorThread = std::thread([this] { MonitorLoop(); });
    }
}

void ThreadPool::Impl::Finalize(ThreadPoolShutdownMode mode) {
    Shutdown(mode);
}

void ThreadPool::Impl::EnqueueTask(std::function<bool(tpdetail::MyTask*)> callable,
                                   tpdetail::MyTask::ExceptionHandler handler,
                                   const std::string& routingKey, int priority,
                                   std::chrono::milliseconds timeout) {
    if (!m_accepting.load()) {
        throw std::runtime_error("ThreadPool has been shut down");
    }

    auto deadline = tpdetail::MyTask::Clock::time_point::max();
    if (timeout.count() > 0) {
        deadline = tpdetail::MyTask::Clock::now() + timeout;
    }
    auto task = std::make_shared<tpdetail::MyTask>(std::move(callable), std::move(handler), priority,
                                                   deadline);
    m_submitted.fetch_add(1, std::memory_order_relaxed);

    ThreadPoolContext context;
    if (m_dispatch->NeedsContext()) {
        context = BuildContext();
    }
    const int index = m_dispatch->GetTargetIndex(routingKey, context);

    std::shared_ptr<StableThread> target;
    {
        std::lock_guard<std::mutex> lock(m_threadsMutex);
        if (index >= 0 && static_cast<std::size_t>(index) < m_stableThreads.size()) {
            target = m_stableThreads[static_cast<std::size_t>(index)];
        }
    }
    if (target) {
        target->CommitTask(std::move(task));
    } else {
        m_primaryQueue->Push(std::move(task));
        NotifyPrimaryQueueChanged();
    }
}

ThreadPoolContext ThreadPool::Impl::BuildContext() const {
    ThreadPoolContext context;
    std::vector<std::shared_ptr<StableThread>> threads;
    {
        std::lock_guard<std::mutex> lock(m_threadsMutex);
        threads = m_stableThreads;
        context.variableThreadCount = m_variableThreads.size();
    }
    context.threadCount = threads.size() + context.variableThreadCount;
    context.activeThreads = m_active.load();
    for (const auto& thread : threads) {
        context.privateQueueBacklog += thread->PendingCount();
        context.threadBacklogs.push_back(thread->PendingCount());
    }
    context.publicQueueBacklog = m_primaryQueue->Size();
    context.longQueueBacklog = m_longQueue.size();
    context.minThreadCount = m_config.MinThreadCount();
    context.maxThreadCount = m_config.MaxThreadCount();
    return context;
}

std::size_t ThreadPool::Impl::PendingTasks() const {
    std::vector<std::shared_ptr<StableThread>> threads;
    {
        std::lock_guard<std::mutex> lock(m_threadsMutex);
        threads = m_stableThreads;
    }
    std::size_t total = m_primaryQueue->Size() + m_longQueue.size();
    for (const auto& thread : threads) {
        total += thread->PendingCount();
    }
    return total;
}

std::size_t ThreadPool::Impl::CancelQueuedTasks() {
    std::size_t count = 0;
    TaskPtr task;
    while (m_primaryQueue->Pop(task, 0)) {
        tpdetail::MyTask::CancelAndNotify(task);
        ++count;
    }
    std::optional<TaskPtr> longTask;
    while ((longTask = m_longQueue.try_pop())) {
        tpdetail::MyTask::CancelAndNotify(*longTask);
        ++count;
    }
    std::vector<std::shared_ptr<StableThread>> threads;
    {
        std::lock_guard<std::mutex> lock(m_threadsMutex);
        threads = m_stableThreads;
    }
    for (auto& thread : threads) {
        count += thread->DiscardAndNotify();
    }
    if (count > 0) {
        m_cancelled.fetch_add(count, std::memory_order_relaxed);
        m_stateCv.notify_all();
    }
    return count;
}

void ThreadPool::Impl::Flush() {
    CancelQueuedTasks();
}

void ThreadPool::Impl::Shutdown(ThreadPoolShutdownMode mode) {
    if (!m_shutdownDone.exchange(true)) {
        m_accepting.store(false);

        if (mode == ThreadPoolShutdownMode::eGraceful) {
            std::unique_lock<std::mutex> lock(m_stateMutex);
            while (PendingTasks() > 0 || m_active.load() > 0) {
                m_stateCv.wait_for(lock, std::chrono::milliseconds(1));
            }
        } else {
            CancelQueuedTasks();
            if (mode == ThreadPoolShutdownMode::eStopAccepting) {
                std::unique_lock<std::mutex> lock(m_stateMutex);
                while (m_active.load() > 0) {
                    m_stateCv.wait_for(lock, std::chrono::milliseconds(1));
                }
            }
        }

        m_stopping.store(true);
        {
            std::lock_guard<std::mutex> lock(m_monitorMutex);
            m_monitorStop.store(true);
        }
        m_monitorCv.notify_all();
        if (m_monitorThread.joinable()) {
            m_monitorThread.join();
        }

        std::vector<std::shared_ptr<StableThread>> stable;
        std::vector<std::shared_ptr<VariableThread>> variable;
        {
            std::lock_guard<std::mutex> lock(m_threadsMutex);
            for (auto& thread : m_stableThreads) {
                thread->RequestStop();
                // 只 notify 不置 stopped 不可靠：等待谓词 m_stopped||!empty 的
                // m_stopped 恒 false，只能靠超时兜底，偶发永久挂起（CHANGELOG §2.1）。
                thread->StopQueue();
                thread->Wake();
                stable.push_back(thread);
            }
            for (auto& thread : m_variableThreads) {
                thread->RequestStop();
                variable.push_back(thread);
            }
        }
        for (auto& thread : stable) thread->Join();
        for (auto& thread : variable) thread->Join();
        {
            std::lock_guard<std::mutex> lock(m_threadsMutex);
            m_stableThreads.clear();
            m_variableThreads.clear();
        }
        m_primaryQueue->Stop();
        m_longQueue.stop();
    }
}

std::size_t ThreadPool::Impl::GetThreadPeerCount() const {
    std::lock_guard<std::mutex> lock(m_threadsMutex);
    return m_stableThreads.size();
}

std::weak_ptr<IThreadPeer> ThreadPool::Impl::GetThreadPeerById(std::size_t index) {
    std::lock_guard<std::mutex> lock(m_threadsMutex);
    if (index >= m_stableThreads.size()) {
        return {};
    }
    return std::weak_ptr<IThreadPeer>(m_stableThreads[index]);
}

bool ThreadPool::Impl::GetPrimaryQueueTask(TaskPtr& out, int timeoutMs) {
    return m_primaryQueue->Pop(out, timeoutMs);
}

bool ThreadPool::Impl::GetSecondaryQueueTask(TaskPtr& out, int timeoutMs) {
    auto task = m_longQueue.pop(timeoutMs);
    if (!task) return false;
    out = std::move(*task);
    return true;
}

void ThreadPool::Impl::NotifyPrimaryQueueChanged() {
    std::vector<std::shared_ptr<StableThread>> threads;
    {
        std::lock_guard<std::mutex> lock(m_threadsMutex);
        threads = m_stableThreads;
    }
    for (auto& thread : threads) {
        thread->Wake();
    }
}

void ThreadPool::Impl::OnTaskStarted() {
    m_active.fetch_add(1, std::memory_order_relaxed);
}

void ThreadPool::Impl::OnTaskFinished(const TaskPtr& task, uint64_t execUs, uint64_t waitUs) {
    // 极短任务在粗分辨率时钟下可能是 0；统计口径保证成功任务至少记 1us。
    execUs = std::max<uint64_t>(execUs, 1);
    waitUs = std::max<uint64_t>(waitUs, 1);
    if (m_active.load() > 0) {
        m_active.fetch_sub(1, std::memory_order_relaxed);
    }
    switch (task->State()) {
    case tpdetail::MyTaskState::eCompleted:
        m_completed.fetch_add(1, std::memory_order_relaxed);
        m_totalExecUs.fetch_add(execUs, std::memory_order_relaxed);
        m_totalWaitUs.fetch_add(waitUs, std::memory_order_relaxed);
        UpdateMax(m_maxExecUs, execUs);
        UpdateMax(m_maxWaitUs, waitUs);
        break;
    case tpdetail::MyTaskState::eFailed:
        m_failed.fetch_add(1, std::memory_order_relaxed);
        break;
    case tpdetail::MyTaskState::eCancelled:
        m_cancelled.fetch_add(1, std::memory_order_relaxed);
        break;
    default:
        break;
    }
    m_stateCv.notify_all();
}

ThreadPoolStatistics ThreadPool::Impl::GetStatistics() const {
    ThreadPoolStatistics stats;
    stats.submitted = m_submitted.load(std::memory_order_relaxed);
    stats.completed = m_completed.load(std::memory_order_relaxed);
    stats.failed = m_failed.load(std::memory_order_relaxed);
    stats.cancelled = m_cancelled.load(std::memory_order_relaxed);
    stats.totalExecUs = m_totalExecUs.load(std::memory_order_relaxed);
    stats.totalWaitUs = m_totalWaitUs.load(std::memory_order_relaxed);
    stats.maxExecUs = m_maxExecUs.load(std::memory_order_relaxed);
    stats.maxWaitUs = m_maxWaitUs.load(std::memory_order_relaxed);
    return stats;
}

void ThreadPool::Impl::SetStatisticsCallback(
    std::function<void(const ThreadPoolStatistics&)> callback) {
    m_statisticsCallback = std::move(callback);
}

std::vector<WorkerSnapshot> ThreadPool::Impl::ThreadStates() const {
    std::vector<std::shared_ptr<StableThread>> stable;
    std::vector<std::shared_ptr<VariableThread>> variable;
    {
        std::lock_guard<std::mutex> lock(m_threadsMutex);
        stable = m_stableThreads;
        for (auto& thread : m_variableThreads) {
            variable.push_back(thread);
        }
    }
    std::vector<WorkerSnapshot> result;
    result.reserve(stable.size() + variable.size() + 1);
    for (const auto& thread : stable) {
        result.push_back(thread->ProbeSnapshot());
    }
    for (const auto& thread : variable) {
        result.push_back(thread->ProbeSnapshot());
    }
    if (m_config.EnableMonitor() && m_monitorThread.joinable()) {
        result.push_back(m_monitorProbe.Snapshot("running"));
    }
    return result;
}

void ThreadPool::Impl::ForeachThread(const std::function<void(std::size_t)>& visitor) {
    std::vector<std::shared_ptr<StableThread>> threads;
    {
        std::lock_guard<std::mutex> lock(m_threadsMutex);
        threads = m_stableThreads;
    }
    for (const auto& thread : threads) {
        visitor(thread->Index());
    }
}

void ThreadPool::Impl::ForeachThread(
    const std::function<void(std::size_t, tpaffinity::NativeHandle)>& visitor) {
    std::vector<std::shared_ptr<StableThread>> threads;
    {
        std::lock_guard<std::mutex> lock(m_threadsMutex);
        threads = m_stableThreads;
    }
    for (const auto& thread : threads) {
        visitor(thread->Index(), thread->NativeHandle());
    }
}

void ThreadPool::Impl::ForeachThread(IThreadVisitor& visitor) {
    std::vector<std::shared_ptr<StableThread>> stable;
    std::vector<std::shared_ptr<VariableThread>> variable;
    {
        std::lock_guard<std::mutex> lock(m_threadsMutex);
        stable = m_stableThreads;
        for (auto& thread : m_variableThreads) variable.push_back(thread);
    }
    for (auto& thread : stable) thread->ApplyVisitor(&visitor);
    for (auto& thread : variable) thread->ApplyVisitor(&visitor);
}

void ThreadPool::Impl::MonitorLoop() {
    const auto interval = m_config.CheckScalingTimeInterval();
    for (;;) {
        {
            m_monitorProbe.SetActivity(WorkerActivity::eWait);
            std::unique_lock<std::mutex> lock(m_monitorMutex);
            if (m_monitorCv.wait_for(lock, interval, [this] { return m_monitorStop.load(); })) {
                break;
            }
        }

        m_monitorProbe.NoteLoopIteration();
        m_monitorProbe.SetActivity(WorkerActivity::eScan);

        const ThreadPoolContext context = BuildContext();
        const ScalingAction action = m_scaling->Evaluate(
            context, static_cast<int>(m_config.PrimaryQueueThreshold()));
        if (action == ScalingAction::eExpand) {
            ExecuteExpansion();
        } else if (action == ScalingAction::eShrink) {
            ExecuteShrinkage();
        }
        ReclaimVariableThreads();
        ReclaimDeadStableThreads();

        // 停滞巡检：仅当 worker 长时间无循环进展且不在 execute 时输出 WARN 快照。
        {
            const auto now = WorkerProbe::Clock::now();
            std::vector<std::shared_ptr<StableThread>> stable;
            std::vector<std::shared_ptr<VariableThread>> variable;
            {
                std::lock_guard<std::mutex> lock(m_threadsMutex);
                stable = m_stableThreads;
                for (auto& thread : m_variableThreads) variable.push_back(thread);
            }
            for (auto& thread : stable) thread->ReportStallIfNeeded(now);
            for (auto& thread : variable) thread->ReportStallIfNeeded(now);
        }

        const ThreadPoolStatistics stats = GetStatistics();
        if (m_statisticsCallback) {
            m_statisticsCallback(stats);
        }
        LOGI("ThreadPool",
             "threads=%zu active=%zu private=%zu public=%zu long=%zu submitted=%zu completed=%zu",
             context.threadCount, context.activeThreads, context.privateQueueBacklog,
             context.publicQueueBacklog, context.longQueueBacklog, stats.submitted, stats.completed);
    }
}

void ThreadPool::Impl::ExecuteExpansion() {
    std::size_t current = 0;
    {
        std::lock_guard<std::mutex> lock(m_threadsMutex);
        current = m_stableThreads.size() + m_variableThreads.size();
    }
    if (current >= m_config.MaxThreadCount()) {
        return;
    }
    auto thread = std::make_shared<VariableThread>(
        this, m_nextVariableIndex.fetch_add(1, std::memory_order_relaxed),
        m_config.VariableThreadLifetime());
    {
        std::lock_guard<std::mutex> lock(m_threadsMutex);
        m_variableThreads.push_back(thread);
    }
    thread->Start(m_onThreadStart, m_onThreadStop);
}

void ThreadPool::Impl::ExecuteShrinkage() {
    std::lock_guard<std::mutex> lock(m_threadsMutex);
    if (!m_variableThreads.empty()) {
        m_variableThreads.back()->RequestStop();
    }
}

void ThreadPool::Impl::ReclaimVariableThreads() {
    std::vector<std::shared_ptr<VariableThread>> victims;
    {
        std::lock_guard<std::mutex> lock(m_threadsMutex);
        for (auto it = m_variableThreads.begin(); it != m_variableThreads.end();) {
            if ((*it)->CanBeShutdown()) {
                victims.push_back(*it);
                it = m_variableThreads.erase(it);
            } else {
                ++it;
            }
        }
    }
    for (auto& thread : victims) {
        thread->RequestStop();
        thread->Join();
    }
}

void ThreadPool::Impl::ReclaimDeadStableThreads() {
    std::vector<std::size_t> deadIndices;
    {
        std::lock_guard<std::mutex> lock(m_threadsMutex);
        for (std::size_t i = 0; i < m_stableThreads.size(); ++i) {
            if (m_stableThreads[i]->IsDead()) {
                deadIndices.push_back(i);
            }
        }
    }
    if (deadIndices.empty()) {
        return;
    }

    std::vector<int> indices;
    {
        std::lock_guard<std::mutex> lock(m_threadsMutex);
        for (std::size_t index : deadIndices) {
            auto& old = m_stableThreads[index];
            old->DiscardAndNotify();
            old->Join();

            StableThread::Config config;
            config.index = index;
            config.privateQueueNum = m_config.PrivateQueueNum();
            config.queueSize = m_config.QueueSize();
            config.taskStealRange = m_config.TaskStealRange();
            config.waitTimeoutMs = static_cast<int>(m_config.WaitTimeout().count());
            config.idleCycleThreshold = m_config.IdleCycleThreshold();
            auto replacement = std::make_shared<StableThread>(this, config);
            replacement->Start(m_onThreadStart, m_onThreadStop);
            m_stableThreads[index] = replacement;
        }
        for (std::size_t i = 0; i < m_stableThreads.size(); ++i) {
            indices.push_back(static_cast<int>(i));
        }
    }
    m_dispatch->UpdateCandidates(indices);
}
