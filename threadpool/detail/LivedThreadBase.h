#pragma once

#include <atomic>
#include <cstdint>
#include <functional>
#include <string>
#include <thread>

#include "base/ThreadAffinity.h"
#include "threadpool/WorkerSnapshot.h"

enum class ThreadStatus {
    eInit,
    eRunning,
    eStopping,
    eStopped
};

inline const char* ThreadStatusName(ThreadStatus status) noexcept {
    switch (status) {
        case ThreadStatus::eInit:     return "init";
        case ThreadStatus::eRunning:  return "running";
        case ThreadStatus::eStopping: return "stopping";
        case ThreadStatus::eStopped:  return "stopped";
    }
    return "unknown";
}

// 线程生命周期外壳：Setup 启动，Run 以 eInit→eRunning CAS 消化"启动前停止"竞态。
// 同时承载维测探针（见 CHANGELOG §5）：热路径低成本，采集在调用方线程完成。
class LivedThreadBase {
public:
    explicit LivedThreadBase(std::string name = "tp-worker") : m_name(std::move(name)), m_probe(m_name) {}
    LivedThreadBase(const LivedThreadBase&) = delete;
    LivedThreadBase& operator=(const LivedThreadBase&) = delete;
    virtual ~LivedThreadBase();

    void Setup(std::function<void()> body);
    virtual void Run();
    void RequestStop();
    void Join();

    bool IsDead() const { return m_status.load() == ThreadStatus::eStopped; }
    bool IsRunning() const { return m_status.load() == ThreadStatus::eRunning; }
    bool IsStopping() const { return m_status.load() == ThreadStatus::eStopping; }
    ThreadStatus Status() const { return m_status.load(); }

    tpaffinity::NativeHandle NativeHandle() const {
        return reinterpret_cast<tpaffinity::NativeHandle>(
            const_cast<std::thread&>(m_thread).native_handle());
    }
    const std::string& Name() const { return m_name; }

    // 维测探针（热路径 relaxed 原子写）。
    void SetActivity(WorkerActivity activity) noexcept { m_probe.SetActivity(activity); }
    void NoteLoopIteration() noexcept { m_probe.NoteLoopIteration(); }
    void NoteTaskExecuted() noexcept { m_probe.NoteTaskExecuted(); }
    void NoteIdle(std::uint64_t us) noexcept { m_probe.NoteIdle(us); }
    WorkerSnapshot ProbeSnapshot() const {
        return m_probe.Snapshot(ThreadStatusName(m_status.load(std::memory_order_relaxed)));
    }
    void ReportStallIfNeeded(WorkerProbe::Clock::time_point now) {
        m_probe.ReportStallIfNeeded(now, ThreadStatusName(m_status.load(std::memory_order_relaxed)));
    }

protected:
    std::thread                   m_thread;
    std::atomic<ThreadStatus>     m_status{ThreadStatus::eInit};
    std::function<void()>         m_body;
    std::string                   m_name;
    WorkerProbe                   m_probe;
};
