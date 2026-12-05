#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <thread>

// 自旋锁：短临界区使用，符合 BasicLockable（可喂给 condition_variable_any）。
class TSpinLock {
public:
    TSpinLock() noexcept = default;
    TSpinLock(const TSpinLock&) = delete;
    TSpinLock& operator=(const TSpinLock&) = delete;

    void lock() noexcept {
        while (m_flag.test_and_set(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
    }

    bool try_lock() noexcept {
        return !m_flag.test_and_set(std::memory_order_acquire);
    }

    void unlock() noexcept {
        m_flag.clear(std::memory_order_release);
    }

private:
    std::atomic_flag m_flag = ATOMIC_FLAG_INIT;
};

// 计数信号量：wait 阻塞，wait_for 限时，signal 放行一个等待者。
class TSemaphore {
public:
    void wait() {
        std::unique_lock<std::mutex> lock(m_mutex);
        m_cv.wait(lock, [this] { return m_count > 0; });
        --m_count;
    }

    // ms < 0 表示无限等待；返回 false 表示超时。
    bool wait_for(int ms) {
        std::unique_lock<std::mutex> lock(m_mutex);
        if (ms < 0) {
            m_cv.wait(lock, [this] { return m_count > 0; });
        } else if (!m_cv.wait_for(lock, std::chrono::milliseconds(ms), [this] { return m_count > 0; })) {
            return false;
        }
        --m_count;
        return true;
    }

    void signal() {
        {
            std::lock_guard<std::mutex> lock(m_mutex);
            ++m_count;
        }
        m_cv.notify_one();
    }

private:
    std::mutex              m_mutex;
    std::condition_variable m_cv;
    int                     m_count = 0;
};
