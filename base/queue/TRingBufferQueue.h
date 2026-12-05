#pragma once

#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <functional>
#include <mutex>
#include <optional>
#include <utility>

#include "base/queue/CircularQueue.h"

// 有背压的线程安全环形缓冲：满时阻塞 / 覆盖最旧 / 丢弃新元素三态。
template <class T, class Lock = std::mutex, class CV = std::condition_variable_any>
class TRingBufferQueue {
public:
    using value_type = T;
    using DiscardHandler = std::function<void(const T&)>;

    explicit TRingBufferQueue(std::size_t capacity = 16)
        : m_buffer(capacity == 0 ? 1 : capacity) {}

    TRingBufferQueue(const TRingBufferQueue&) = delete;
    TRingBufferQueue& operator=(const TRingBufferQueue&) = delete;
    ~TRingBufferQueue() { stop(); }

    // 满则阻塞等待空位（stop 后返回 false）。
    bool push(const T& value) { return push_impl(value, eBlock); }
    bool push(T&& value) { return push_impl(std::move(value), eBlock); }

    // 满则覆盖最旧（计数记入 overrun_counter）。
    bool push_or_replace(const T& value) { return push_impl(value, eReplace); }
    bool push_or_replace(T&& value) { return push_impl(std::move(value), eReplace); }

    // 满则丢弃新元素（计数记入 discard_counter），返回 false。
    bool push_or_discard(const T& value) { return push_impl(value, eDiscard); }
    bool push_or_discard(T&& value) { return push_impl(std::move(value), eDiscard); }

    std::optional<T> pop() { return wait_and_pop(-1); }
    std::optional<T> pop(int timeoutMs) { return wait_and_pop(timeoutMs); }
    std::optional<T> try_pop() { return wait_and_pop(0); }

    bool pop(T& out, int timeoutMs = -1) {
        auto value = wait_and_pop(timeoutMs);
        if (!value) return false;
        out = std::move(*value);
        return true;
    }
    bool try_pop(T& out) { return pop(out, 0); }

    void stop() {
        {
            std::unique_lock<Lock> lock(m_lock);
            m_stopped = true;
        }
        m_notEmpty.notify_all();
        m_notFull.notify_all();
    }

    bool stopped() const {
        std::unique_lock<Lock> lock(m_lock);
        return m_stopped;
    }

    void setDiscardHandler(DiscardHandler handler) {
        std::unique_lock<Lock> lock(m_lock);
        m_discardHandler = std::move(handler);
    }

    std::size_t size() const {
        std::unique_lock<Lock> lock(m_lock);
        return m_buffer.size();
    }
    bool empty() const {
        std::unique_lock<Lock> lock(m_lock);
        return m_buffer.empty();
    }
    bool full() const {
        std::unique_lock<Lock> lock(m_lock);
        return m_buffer.full();
    }
    std::size_t capacity() const {
        std::unique_lock<Lock> lock(m_lock);
        return m_buffer.capacity();
    }

    std::size_t overrun_counter() const {
        std::unique_lock<Lock> lock(m_lock);
        return m_buffer.overrun_counter();
    }
    std::size_t discard_counter() const {
        std::unique_lock<Lock> lock(m_lock);
        return m_discardCount;
    }

    void clear() {
        std::unique_lock<Lock> lock(m_lock);
        m_buffer.clear();
    }

private:
    enum PushMode { eBlock, eReplace, eDiscard };

    template <class V>
    bool push_impl(V&& value, PushMode mode) {
        std::unique_lock<Lock> lock(m_lock);
        if (m_stopped) return false;
        if (m_buffer.full()) {
            if (mode == eBlock) {
                const auto ready = [this] { return m_stopped || !m_buffer.full(); };
                m_notFull.wait(lock, ready);
                if (m_stopped) return false;
            } else if (mode == eDiscard) {
                ++m_discardCount;
                auto handler = m_discardHandler;
                lock.unlock();
                if (handler) handler(value);
                return false;
            }
            // eReplace 直接覆盖，CircularQueue 内部会计 overrun。
        }
        m_buffer.push_back(std::forward<V>(value));
        lock.unlock();
        m_notEmpty.notify_one();
        return true;
    }

    std::optional<T> wait_and_pop(int timeoutMs) {
        std::unique_lock<Lock> lock(m_lock);
        const auto ready = [this] { return m_stopped || !m_buffer.empty(); };
        if (timeoutMs < 0) {
            m_notEmpty.wait(lock, ready);
        } else if (timeoutMs == 0) {
            if (!ready()) return std::nullopt;
        } else if (!m_notEmpty.wait_for(lock, std::chrono::milliseconds(timeoutMs), ready)) {
            return std::nullopt;
        }
        const bool wasFull = m_buffer.full();
        auto value = m_buffer.pop_front();
        lock.unlock();
        if (wasFull) m_notFull.notify_one();
        return value;
    }

    mutable Lock            m_lock;
    CV                      m_notEmpty;
    CV                      m_notFull;
    CircularQueue<T>        m_buffer;
    bool                    m_stopped = false;
    std::size_t             m_discardCount = 0;
    DiscardHandler          m_discardHandler;
};
