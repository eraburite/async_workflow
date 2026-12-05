#pragma once

#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <deque>
#include <mutex>
#include <optional>
#include <utility>

// 双端并发队列：FIFO 消费、LIFO/窃取从队尾取，支持 stop 唤醒与限时等待。
template <class T, class Lock = std::mutex>
class ThreadSafeDeQueue {
public:
    using value_type = T;

    ThreadSafeDeQueue() = default;
    ThreadSafeDeQueue(const ThreadSafeDeQueue&) = delete;
    ThreadSafeDeQueue& operator=(const ThreadSafeDeQueue&) = delete;
    ~ThreadSafeDeQueue() { stop(); }

    void push_front(const T& value) {
        {
            std::unique_lock<Lock> lock(m_lock);
            if (m_stopped) return;
            m_queue.push_front(value);
        }
        m_cv.notify_one();
    }

    void push_front(T&& value) {
        {
            std::unique_lock<Lock> lock(m_lock);
            if (m_stopped) return;
            m_queue.push_front(std::move(value));
        }
        m_cv.notify_one();
    }

    void push_back(const T& value) {
        {
            std::unique_lock<Lock> lock(m_lock);
            if (m_stopped) return;
            m_queue.push_back(value);
        }
        m_cv.notify_one();
    }

    void push_back(T&& value) {
        {
            std::unique_lock<Lock> lock(m_lock);
            if (m_stopped) return;
            m_queue.push_back(std::move(value));
        }
        m_cv.notify_one();
    }

    template <class... Args>
    void emplace_back(Args&&... args) {
        {
            std::unique_lock<Lock> lock(m_lock);
            if (m_stopped) return;
            m_queue.emplace_back(std::forward<Args>(args)...);
        }
        m_cv.notify_one();
    }

    // 无限等待；stop() 后返回 nullopt。
    std::optional<T> pop_front() { return wait_and_pop([this] { return take_front(); }, -1); }
    std::optional<T> pop_back() { return wait_and_pop([this] { return take_back(); }, -1); }

    // timeoutMs < 0 无限等待，== 0 非阻塞，> 0 限时。
    std::optional<T> pop_front(int timeoutMs) { return wait_and_pop([this] { return take_front(); }, timeoutMs); }
    std::optional<T> pop_back(int timeoutMs) { return wait_and_pop([this] { return take_back(); }, timeoutMs); }

    std::optional<T> try_pop_front() { return pop_front(0); }
    std::optional<T> try_pop_back() { return pop_back(0); }

    // 出参式重载（工作窃取热路径避免 optional 拷贝）。
    bool try_pop_front(T& out) {
        auto value = pop_front(0);
        if (!value) return false;
        out = std::move(*value);
        return true;
    }
    bool try_pop_back(T& out) {
        auto value = pop_back(0);
        if (!value) return false;
        out = std::move(*value);
        return true;
    }

    bool pop_front(T& out, int timeoutMs) {
        auto value = pop_front(timeoutMs);
        if (!value) return false;
        out = std::move(*value);
        return true;
    }
    bool pop_back(T& out, int timeoutMs) {
        auto value = pop_back(timeoutMs);
        if (!value) return false;
        out = std::move(*value);
        return true;
    }

    std::optional<T> try_pop() { return try_pop_front(); }
    std::optional<T> pop() { return pop_front(); }
    std::optional<T> pop(int timeoutMs) { return pop_front(timeoutMs); }

    void stop() {
        {
            std::unique_lock<Lock> lock(m_lock);
            m_stopped = true;
        }
        m_cv.notify_all();
    }

    bool stopped() const {
        std::unique_lock<Lock> lock(m_lock);
        return m_stopped;
    }

    // 唤醒因超时等待的线程（不改变 stopped 状态）。
    void notifyAll() { m_cv.notify_all(); }

    std::size_t size() const {
        std::unique_lock<Lock> lock(m_lock);
        return m_queue.size();
    }

    bool empty() const {
        std::unique_lock<Lock> lock(m_lock);
        return m_queue.empty();
    }

    void clear() {
        std::unique_lock<Lock> lock(m_lock);
        m_queue.clear();
    }

    // 丢弃全部排队元素并返回数量，供上层精确回退"排队中"计数。
    std::size_t discardAndCount() {
        std::unique_lock<Lock> lock(m_lock);
        const std::size_t count = m_queue.size();
        m_queue.clear();
        return count;
    }

private:
    T take_front() {
        T value = std::move(m_queue.front());
        m_queue.pop_front();
        return value;
    }

    T take_back() {
        T value = std::move(m_queue.back());
        m_queue.pop_back();
        return value;
    }

    template <class Get>
    std::optional<T> wait_and_pop(Get&& get, int timeoutMs) {
        std::unique_lock<Lock> lock(m_lock);
        const auto ready = [this] { return m_stopped || !m_queue.empty(); };
        if (timeoutMs < 0) {
            m_cv.wait(lock, ready);
        } else if (timeoutMs == 0) {
            if (!ready()) return std::nullopt;
        } else if (!m_cv.wait_for(lock, std::chrono::milliseconds(timeoutMs), ready)) {
            return std::nullopt;
        }
        if (m_queue.empty()) {
            return std::nullopt;
        }
        return std::optional<T>(get());
    }

    mutable Lock                    m_lock;
    std::condition_variable_any     m_cv;
    std::deque<T>                   m_queue;
    bool                            m_stopped = false;
};
