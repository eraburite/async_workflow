#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <vector>

#include "threadpool/IDispatchStrategy.h"
#include "threadpool/IScalingStrategy.h"
#include "threadpool/ISchedulingStrategy.h"

enum class ThreadPoolShutdownMode {
    eImmediate,     // 立即停止：排队任务丢弃
    eStopAccepting, // 停止接收：等运行中任务结束，排队任务丢弃
    eGraceful       // 优雅退出：排队与运行中的任务全部完成
};

using ShutdownMode = ThreadPoolShutdownMode;

// 策略输入快照。
struct ThreadPoolContext {
    std::size_t threadCount = 0;
    std::size_t activeThreads = 0;
    std::size_t privateQueueBacklog = 0;
    std::vector<std::size_t> threadBacklogs;
    std::size_t publicQueueBacklog = 0;
    std::size_t longQueueBacklog = 0;

    // 供扩缩容策略判断边界（不属于最小契约，额外提供）。
    std::size_t minThreadCount = 0;
    std::size_t maxThreadCount = 0;
    std::size_t variableThreadCount = 0;
};

// 统计快照；两组字段名指向同一份数据。
struct ThreadPoolStatistics {
    union { std::size_t submitted = 0; std::size_t totalSubmitted; };
    union { std::size_t completed = 0; std::size_t totalCompleted; };
    union { std::size_t failed = 0;    std::size_t totalFailed; };
    union { std::size_t cancelled = 0; std::size_t totalCancelled; };

    union { uint64_t totalExecUs = 0; uint64_t total_exec_us; };
    union { uint64_t totalWaitUs = 0; uint64_t total_wait_us; };
    union { uint64_t maxExecUs = 0;    uint64_t max_exec_us; };
    union { uint64_t maxWaitUs = 0;    uint64_t max_wait_us; };

    double AvgExecutionTimeUs() const {
        return completed ? static_cast<double>(totalExecUs) / completed : 0.0;
    }
    double AvgWaitTimeUs() const {
        return completed ? static_cast<double>(totalWaitUs) / completed : 0.0;
    }
    double avgExecUs() const { return AvgExecutionTimeUs(); }
    double avgWaitUs() const { return AvgWaitTimeUs(); }
    double avg_exec_us() const { return AvgExecutionTimeUs(); }
    double avg_wait_us() const { return AvgWaitTimeUs(); }
};

class ThreadPoolConfig {
public:
    ThreadPoolConfig();

    // 流式 setter 与只读 getter 同名重载。
    ThreadPoolConfig& MinThreadCount(std::size_t count);
    std::size_t MinThreadCount() const { return m_minThreadNum; }

    ThreadPoolConfig& MaxThreadCount(std::size_t count);
    std::size_t MaxThreadCount() const { return m_maxThreadNum; }

    ThreadPoolConfig& QueueSize(std::size_t size);
    std::size_t QueueSize() const { return m_queueSize; }

    ThreadPoolConfig& EnableMonitor(bool enable);
    bool EnableMonitor() const { return m_enableMonitor; }

    ThreadPoolConfig& CheckScalingTimeInterval(std::chrono::milliseconds interval);
    std::chrono::milliseconds CheckScalingTimeInterval() const { return m_checkScalingTimeInterval; }

    ThreadPoolConfig& ShutdownMode(ThreadPoolShutdownMode mode);
    ThreadPoolShutdownMode ShutdownMode() const { return m_shutdownMode; }

    ThreadPoolConfig& SetDispatchStrategy(std::shared_ptr<IDispatchStrategy> strategy);
    std::shared_ptr<IDispatchStrategy> DispatchStrategy() const { return m_dispatchStrategy; }

    ThreadPoolConfig& SetSchedulingStrategy(std::shared_ptr<ISchedulingStrategy> strategy);
    std::shared_ptr<ISchedulingStrategy> SchedulingStrategy() const { return m_schedulingStrategy; }

    ThreadPoolConfig& SetScalingStrategy(std::shared_ptr<IScalingStrategy> strategy);
    std::shared_ptr<IScalingStrategy> ScalingStrategy() const { return m_scalingStrategy; }

    ThreadPoolConfig& PrimaryQueueThreshold(std::size_t threshold);
    std::size_t PrimaryQueueThreshold() const { return m_primaryQueueThreshold; }

    ThreadPoolConfig& PrivateQueueNum(std::size_t count);
    std::size_t PrivateQueueNum() const { return m_privateQueueNum; }
    ThreadPoolConfig& EnablePrivateQueue(std::size_t count) { return PrivateQueueNum(count); }

    ThreadPoolConfig& TaskStealRange(std::size_t range);
    std::size_t TaskStealRange() const { return m_taskStealRange; }

    ThreadPoolConfig& IdleCycleThreshold(std::size_t threshold);
    std::size_t IdleCycleThreshold() const { return m_idleCycleThreshold; }

    ThreadPoolConfig& WaitTimeout(std::chrono::milliseconds timeout);
    std::chrono::milliseconds WaitTimeout() const { return m_waitTimeout; }

    ThreadPoolConfig& VariableThreadLifetime(int lifetime);
    int VariableThreadLifetime() const { return m_variableThreadLifetime; }

    ThreadPoolConfig& SetStatisticsCallback(std::function<void(const ThreadPoolStatistics&)> callback);
    const std::function<void(const ThreadPoolStatistics&)>& StatisticsCallback() const { return m_statisticsCallback; }

    // 兼容旧命名的 getter。
    std::size_t minThreadNum() const { return m_minThreadNum; }
    std::size_t maxThreadNum() const { return m_maxThreadNum; }
    std::size_t primaryQueueThreshold() const { return m_primaryQueueThreshold; }
    std::size_t privateQueueNum() const { return m_privateQueueNum; }
    std::size_t taskStealRange() const { return m_taskStealRange; }
    std::size_t idleCycleThreshold() const { return m_idleCycleThreshold; }
    std::chrono::milliseconds waitTimeout() const { return m_waitTimeout; }
    bool enableMonitor() const { return m_enableMonitor; }
    std::chrono::milliseconds checkScalingTimeInterval() const { return m_checkScalingTimeInterval; }
    ThreadPoolShutdownMode shutdownMode() const { return m_shutdownMode; }

    static ThreadPoolConfig Default();
    static ThreadPoolConfig CpuBound();
    static ThreadPoolConfig IoBound();
    static ThreadPoolConfig SingleThreaded();
    static ThreadPoolConfig HighThroughput();
    static ThreadPoolConfig LowLatency();

private:
    std::size_t m_minThreadNum = 1;
    std::size_t m_maxThreadNum = 1;
    std::size_t m_queueSize = 1024;
    std::size_t m_primaryQueueThreshold = 0;
    std::size_t m_privateQueueNum = 0;
    std::size_t m_taskStealRange = 3;
    std::size_t m_idleCycleThreshold = 0;
    std::chrono::milliseconds m_waitTimeout{5};
    int m_variableThreadLifetime = 50;
    bool m_enableMonitor = true;
    std::chrono::milliseconds m_checkScalingTimeInterval{5000};
    ThreadPoolShutdownMode m_shutdownMode = ThreadPoolShutdownMode::eGraceful;

    std::shared_ptr<IDispatchStrategy>   m_dispatchStrategy;
    std::shared_ptr<ISchedulingStrategy> m_schedulingStrategy;
    std::shared_ptr<IScalingStrategy>    m_scalingStrategy;
    std::function<void(const ThreadPoolStatistics&)> m_statisticsCallback;
};
