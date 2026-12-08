#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <string>
#include <utility>

#include "base/Log.h"

// 工作线程维测快照类型（见 CHANGELOG §5）。
// 热路径只做 relaxed 原子写，快照拼装在采集线程完成，避免在执行线程格式化。

enum class WorkerActivity {
    eInit,
    eTakeOwn,
    eTakeCommon,
    eSteal,
    eWait,
    eExecute,
    eSharedPop,
    eScan,
    eExit,
};

inline const char* WorkerActivityName(WorkerActivity activity) noexcept {
    switch (activity) {
        case WorkerActivity::eInit:       return "init";
        case WorkerActivity::eTakeOwn:    return "take-own";
        case WorkerActivity::eTakeCommon: return "take-common";
        case WorkerActivity::eSteal:      return "steal";
        case WorkerActivity::eWait:       return "wait";
        case WorkerActivity::eExecute:    return "execute";
        case WorkerActivity::eSharedPop:  return "shared-pop";
        case WorkerActivity::eScan:       return "scan";
        case WorkerActivity::eExit:       return "exit";
    }
    return "unknown";
}

struct WorkerSnapshot {
    std::string    name;
    std::string    status;
    WorkerActivity activity{WorkerActivity::eInit};
    std::uint64_t  iterations{0};
    std::uint64_t  tasks{0};
    std::uint64_t  idleUs{0};

    std::string Describe() const {
        std::string out;
        out.reserve(name.size() + 96);
        out += name;
        out += " status=" + status;
        out += " activity=" + std::string(WorkerActivityName(activity));
        out += " iterations=" + std::to_string(iterations);
        out += " tasks=" + std::to_string(tasks);
        out += " idleUs=" + std::to_string(idleUs);
        return out;
    }
};

// 轻量探针：由 LivedThreadBase 内嵌，监控线程亦持有独立实例。
// 所有热路径方法只做 1~3 次 relaxed 原子写，无锁、无格式化。
class WorkerProbe {
public:
    using Clock = std::chrono::steady_clock;

    explicit WorkerProbe(std::string name = "tp-worker")
        : m_name(std::move(name)), m_lastProgress(Clock::now()) {}

    void SetName(std::string name) { m_name = std::move(name); }
    const std::string& Name() const noexcept { return m_name; }

    void SetActivity(WorkerActivity activity) noexcept {
        m_activity.store(activity, std::memory_order_relaxed);
    }
    void NoteLoopIteration() noexcept {
        m_iterations.fetch_add(1, std::memory_order_relaxed);
    }
    void NoteTaskExecuted() noexcept {
        m_tasks.fetch_add(1, std::memory_order_relaxed);
    }
    void NoteIdle(std::uint64_t us) noexcept {
        m_idleUs.fetch_add(us, std::memory_order_relaxed);
    }

    WorkerSnapshot Snapshot(const std::string& status) const {
        WorkerSnapshot s;
        s.name = m_name;
        s.status = status;
        s.activity = m_activity.load(std::memory_order_relaxed);
        s.iterations = m_iterations.load(std::memory_order_relaxed);
        s.tasks = m_tasks.load(std::memory_order_relaxed);
        s.idleUs = m_idleUs.load(std::memory_order_relaxed);
        return s;
    }

    // 仅当活动不在 execute（长任务属正常负载）且超过阈值无循环进展时告警一次。
    // 同一停滞窗口只报一次；循环恢复推进后自动解除。
    // 由调用方串行调用（监控线程或手动巡检），控制字段无需原子。
    void ReportStallIfNeeded(Clock::time_point now, const std::string& status) {
        const std::uint64_t iterations = m_iterations.load(std::memory_order_relaxed);
        if (iterations != m_lastIterations) {
            m_lastIterations = iterations;
            m_lastProgress = now;
            m_stallReported = false;
            return;
        }
        if (m_stallReported) {
            return;
        }
        const WorkerActivity activity = m_activity.load(std::memory_order_relaxed);
        if (activity == WorkerActivity::eExecute) {
            return;
        }
        const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
            now - m_lastProgress).count();
        if (elapsedMs >= static_cast<std::int64_t>(StallThresholdMs())) {
            m_stallReported = true;
            LOGW("ThreadPool", "worker stall: %s", Snapshot(status).Describe().c_str());
        }
    }

    static std::uint64_t StallThresholdMs() noexcept {
        static const std::uint64_t threshold = [] {
            const char* env = std::getenv("TP_STALL_WARN_MS");
            if (env == nullptr || *env == '\0') {
                return 3000ULL;
            }
            char* end = nullptr;
            const unsigned long long value = std::strtoull(env, &end, 10);
            return value > 0 ? static_cast<std::uint64_t>(value) : 3000ULL;
        }();
        return threshold;
    }

private:
    std::string                 m_name;
    std::atomic<WorkerActivity> m_activity{WorkerActivity::eInit};
    std::atomic<std::uint64_t>  m_iterations{0};
    std::atomic<std::uint64_t>  m_tasks{0};
    std::atomic<std::uint64_t>  m_idleUs{0};

    std::uint64_t   m_lastIterations{0};
    Clock::time_point m_lastProgress;
    bool            m_stallReported{false};
};
