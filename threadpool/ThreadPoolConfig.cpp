#include "threadpool/ThreadPoolConfig.h"

#include <algorithm>
#include <thread>

#include "threadpool/strategies/HashStripingStrategy.h"
#include "threadpool/strategies/LeastLoadStrategy.h"

namespace {

std::size_t HardwareThreads() {
    const unsigned int count = std::thread::hardware_concurrency();
    return count == 0 ? 1 : static_cast<std::size_t>(count);
}

}  // namespace

ThreadPoolConfig::ThreadPoolConfig() : m_maxThreadNum(HardwareThreads()) {}

ThreadPoolConfig& ThreadPoolConfig::MinThreadCount(std::size_t count) {
    m_minThreadNum = std::max<std::size_t>(1, count);
    if (m_minThreadNum > m_maxThreadNum) {
        m_maxThreadNum = m_minThreadNum;
    }
    return *this;
}

ThreadPoolConfig& ThreadPoolConfig::MaxThreadCount(std::size_t count) {
    m_maxThreadNum = std::max<std::size_t>(1, count);
    if (m_minThreadNum > m_maxThreadNum) {
        m_minThreadNum = m_maxThreadNum;
    }
    return *this;
}

ThreadPoolConfig& ThreadPoolConfig::QueueSize(std::size_t size) {
    m_queueSize = size == 0 ? 1 : size;
    return *this;
}

ThreadPoolConfig& ThreadPoolConfig::EnableMonitor(bool enable) {
    m_enableMonitor = enable;
    return *this;
}

ThreadPoolConfig& ThreadPoolConfig::CheckScalingTimeInterval(std::chrono::milliseconds interval) {
    m_checkScalingTimeInterval = interval.count() > 0 ? interval : std::chrono::milliseconds(1);
    return *this;
}

ThreadPoolConfig& ThreadPoolConfig::ShutdownMode(ThreadPoolShutdownMode mode) {
    m_shutdownMode = mode;
    return *this;
}

ThreadPoolConfig& ThreadPoolConfig::SetDispatchStrategy(std::shared_ptr<IDispatchStrategy> strategy) {
    m_dispatchStrategy = std::move(strategy);
    return *this;
}

ThreadPoolConfig& ThreadPoolConfig::SetSchedulingStrategy(std::shared_ptr<ISchedulingStrategy> strategy) {
    m_schedulingStrategy = std::move(strategy);
    return *this;
}

ThreadPoolConfig& ThreadPoolConfig::SetScalingStrategy(std::shared_ptr<IScalingStrategy> strategy) {
    m_scalingStrategy = std::move(strategy);
    return *this;
}

ThreadPoolConfig& ThreadPoolConfig::PrimaryQueueThreshold(std::size_t threshold) {
    m_primaryQueueThreshold = threshold;
    return *this;
}

ThreadPoolConfig& ThreadPoolConfig::PrivateQueueNum(std::size_t count) {
    m_privateQueueNum = count;
    return *this;
}

ThreadPoolConfig& ThreadPoolConfig::TaskStealRange(std::size_t range) {
    m_taskStealRange = range;
    return *this;
}

ThreadPoolConfig& ThreadPoolConfig::IdleCycleThreshold(std::size_t threshold) {
    m_idleCycleThreshold = threshold;
    return *this;
}

ThreadPoolConfig& ThreadPoolConfig::WaitTimeout(std::chrono::milliseconds timeout) {
    m_waitTimeout = timeout.count() >= 0 ? timeout : std::chrono::milliseconds(1);
    return *this;
}

ThreadPoolConfig& ThreadPoolConfig::VariableThreadLifetime(int lifetime) {
    m_variableThreadLifetime = lifetime > 0 ? lifetime : 1;
    return *this;
}

ThreadPoolConfig& ThreadPoolConfig::SetStatisticsCallback(
    std::function<void(const ThreadPoolStatistics&)> callback) {
    m_statisticsCallback = std::move(callback);
    return *this;
}

ThreadPoolConfig ThreadPoolConfig::Default() {
    ThreadPoolConfig config;
    config.MinThreadCount(1).MaxThreadCount(HardwareThreads()).EnableMonitor(false);
    return config;
}

ThreadPoolConfig ThreadPoolConfig::CpuBound() {
    ThreadPoolConfig config;
    const std::size_t threads = HardwareThreads();
    config.MinThreadCount(threads).MaxThreadCount(threads).EnableMonitor(false);
    config.SetDispatchStrategy(std::make_shared<LeastLoadStrategy>());
    return config;
}

ThreadPoolConfig ThreadPoolConfig::IoBound() {
    ThreadPoolConfig config;
    const std::size_t threads = HardwareThreads();
    config.MinThreadCount(threads).MaxThreadCount(threads * 2).EnableMonitor(true);
    return config;
}

ThreadPoolConfig ThreadPoolConfig::SingleThreaded() {
    ThreadPoolConfig config;
    config.MinThreadCount(1).MaxThreadCount(1).EnableMonitor(false);
    return config;
}

ThreadPoolConfig ThreadPoolConfig::HighThroughput() {
    ThreadPoolConfig config;
    const std::size_t threads = HardwareThreads();
    config.MinThreadCount(threads).MaxThreadCount(threads * 2).EnableMonitor(true);
    config.CheckScalingTimeInterval(std::chrono::milliseconds(20));
    return config;
}

ThreadPoolConfig ThreadPoolConfig::LowLatency() {
    ThreadPoolConfig config;
    config.MinThreadCount(1).MaxThreadCount(HardwareThreads()).EnableMonitor(true);
    config.SetDispatchStrategy(std::make_shared<HashStripingStrategy>());
    config.TaskStealRange(1).WaitTimeout(std::chrono::milliseconds(1));
    config.CheckScalingTimeInterval(std::chrono::milliseconds(10));
    return config;
}
