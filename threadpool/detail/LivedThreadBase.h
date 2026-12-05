#pragma once

#include <atomic>
#include <cstdint>
#include <functional>
#include <string>
#include <thread>

#include "base/ThreadAffinity.h"

enum class ThreadStatus {
    eInit,
    eRunning,
    eStopping,
    eStopped
};

// 线程生命周期外壳：Setup 启动，Run 以 eInit→eRunning CAS 消化"启动前停止"竞态。
class LivedThreadBase {
public:
    explicit LivedThreadBase(std::string name = "tp-worker") : m_name(std::move(name)) {}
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

protected:
    std::thread                   m_thread;
    std::atomic<ThreadStatus>     m_status{ThreadStatus::eInit};
    std::function<void()>         m_body;
    std::string                   m_name;
};
