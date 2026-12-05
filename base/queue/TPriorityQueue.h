#pragma once

#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <functional>
#include <mutex>
#include <optional>
#include <queue>
#include <utility>
#include <vector>

// Compare 表达"优先级次序"：Compare(a,b)==true 表示 a 应先出队。
// 默认 std::less<T> 即数值小者先出；内部用反向比较器驱动 std::priority_queue。
template <class T, class Compare = std::less<T>, class Lock = std::mutex,
          class CV = std::condition_variable_any>
class TPriorityQueue {
private:
    struct ReversedCompare {
        Compare compare{};
        ReversedCompare() = default;
        explicit ReversedCompare(Compare c) : compare(std::move(c)) {}
        bool operator()(const T& a, const T& b) const { return compare(b, a); }
    };

public:
    using value_type = T;
    using container_type = std::priority_queue<T, std::vector<T>, ReversedCompare>;

    TPriorityQueue() = default;
    explicit TPriorityQueue(Compare compare) : m_heap(ReversedCompare{std::move(compare)}) {}
    TPriorityQueue(const TPriorityQueue&) = delete;
    TPriorityQueue& operator=(const TPriorityQueue&) = delete;
    ~TPriorityQueue() { stop(); }

    void push(const T& value) {
        {
            std::unique_lock<Lock> lock(m_lock);
            if (m_stopped) return;
            m_heap.push(value);
        }
        m_cv.notify_one();
    }

    void push(T&& value) {
        {
            std::unique_lock<Lock> lock(m_lock);
            if (m_stopped) return;
            m_heap.push(std::move(value));
        }
        m_cv.notify_one();
    }

    template <class... Args>
    void emplace(Args&&... args) {
        {
            std::unique_lock<Lock> lock(m_lock);
            if (m_stopped) return;
            m_heap.emplace(std::forward<Args>(args)...);
        }
        m_cv.notify_one();
    }

    // timeoutMs < 0 无限等待，== 0 非阻塞，> 0 限时。
    std::optional<T> pop() { return wait_and_pop(-1); }
    std::optional<T> pop(int timeoutMs) { return wait_and_pop(timeoutMs); }
    std::optional<T> try_pop() { return wait_and_pop(0); }

    bool pop(T& out, int timeoutMs) {
        auto value = wait_and_pop(timeoutMs);
        if (!value) return false;
        out = std::move(*value);
        return true;
    }
    bool pop(T& out) { return pop(out, -1); }
    bool try_pop(T& out) { return pop(out, 0); }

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

    void notifyAll() { m_cv.notify_all(); }

    std::size_t size() const {
        std::unique_lock<Lock> lock(m_lock);
        return m_heap.size();
    }

    bool empty() const {
        std::unique_lock<Lock> lock(m_lock);
        return m_heap.empty();
    }

    void clear() {
        std::unique_lock<Lock> lock(m_lock);
        m_heap = container_type(ReversedCompare{m_compare});
    }

private:
    std::optional<T> wait_and_pop(int timeoutMs) {
        std::unique_lock<Lock> lock(m_lock);
        const auto ready = [this] { return m_stopped || !m_heap.empty(); };
        if (timeoutMs < 0) {
            m_cv.wait(lock, ready);
        } else if (timeoutMs == 0) {
            if (!ready()) return std::nullopt;
        } else if (!m_cv.wait_for(lock, std::chrono::milliseconds(timeoutMs), ready)) {
            return std::nullopt;
        }
        if (m_heap.empty()) {
            return std::nullopt;
        }
        T value = m_heap.top();
        m_heap.pop();
        return std::optional<T>(std::move(value));
    }

    mutable Lock                m_lock;
    CV                          m_cv;
    Compare                     m_compare{};
    container_type              m_heap;
    bool                        m_stopped = false;
};
