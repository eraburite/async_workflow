#pragma once

#include <atomic>
#include <condition_variable>
#include <mutex>

namespace dagflow {
namespace detail {

// cancel/yield 跨线程标志 + 检查点。
// 检查点只放在派发点：暂停只拦派发，不打断执行中任务。
class RunControl {
public:
    void cancel() {
        {
            std::lock_guard<std::mutex> lock(m_mutex);
            m_cancelled = true;
            m_yielding = false;  // 取消优先于暂停
        }
        m_cv.notify_all();
    }

    void yield() {
        {
            std::lock_guard<std::mutex> lock(m_mutex);
            if (!m_cancelled) {
                m_yielding = true;
            }
        }
        m_cv.notify_all();
    }

    void resume() {
        {
            std::lock_guard<std::mutex> lock(m_mutex);
            m_yielding = false;
        }
        m_cv.notify_all();
    }

    bool cancelled() const { return m_cancelled.load(std::memory_order_acquire); }
    bool yielding() const { return m_yielding.load(std::memory_order_acquire); }

    void checkpoint() {
        if (m_cancelled.load(std::memory_order_acquire)) {
            return;
        }
        std::unique_lock<std::mutex> lock(m_mutex);
        m_cv.wait(lock, [this]() {
            return !m_yielding.load(std::memory_order_relaxed) ||
                   m_cancelled.load(std::memory_order_relaxed);
        });
    }

    void reset() {
        {
            std::lock_guard<std::mutex> lock(m_mutex);
            m_cancelled = false;
            m_yielding = false;
        }
        m_cv.notify_all();
    }

private:
    std::atomic<bool> m_cancelled{false};
    std::atomic<bool> m_yielding{false};
    std::mutex m_mutex;
    std::condition_variable m_cv;
};

}  // namespace detail
}  // namespace dagflow
