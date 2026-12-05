#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <mutex>
#include <thread>

#include "dagflow/IPeriodicJob.h"

namespace dagflow {

// 自建线程 + 条件变量的周期任务。tick() 运行在独立线程，无 try/catch，
// 任务体必须自行兜底异常；析构隐式 stop()。
class PeriodicJob : public IPeriodicJob {
public:
    PeriodicJob() = default;
    ~PeriodicJob() override { stop(); }

    PeriodicJob(const PeriodicJob&) = delete;
    PeriodicJob& operator=(const PeriodicJob&) = delete;

    void setInterval(std::chrono::milliseconds interval) {
        std::lock_guard<std::mutex> lock(m_mutex);
        m_interval = interval;
    }

    void start() {
        std::lock_guard<std::mutex> lock(m_mutex);
        if (m_running.exchange(true)) {
            return;
        }
        m_stop = false;
        m_thread = std::thread([this]() { runLoop(); });
    }

    void stop() {
        {
            std::lock_guard<std::mutex> lock(m_mutex);
            if (!m_running.exchange(false)) {
                return;
            }
            m_stop = true;
        }
        m_cv.notify_all();
        if (m_thread.joinable()) {
            m_thread.join();
        }
    }

    bool running() const override { return m_running.load(); }
    std::size_t tickCount() const override { return m_tickCount.load(); }

private:
    void runLoop() {
        for (;;) {
            {
                std::unique_lock<std::mutex> lock(m_mutex);
                m_cv.wait_for(lock, m_interval, [this]() { return m_stop.load(); });
                if (m_stop.load()) {
                    return;
                }
            }
            tick();
            m_tickCount.fetch_add(1, std::memory_order_relaxed);
        }
    }

    std::atomic<bool> m_running{false};
    std::atomic<bool> m_stop{false};
    std::atomic<std::size_t> m_tickCount{0};
    std::chrono::milliseconds m_interval{10};
    std::mutex m_mutex;
    std::condition_variable m_cv;
    std::thread m_thread;
};

}  // namespace dagflow
