#pragma once

#include <cstddef>
#include <optional>
#include <utility>
#include <vector>

// 定容环形队列（非线程安全）：满则覆盖最旧元素并对 overrun_counter 计数。
template <class T>
class CircularQueue {
public:
    using value_type = T;

    explicit CircularQueue(std::size_t capacity = 16)
        : m_capacity(capacity == 0 ? 1 : capacity), m_data(m_capacity) {}

    bool push_back(const T& value) {
        if (m_capacity == 0) return false;
        const std::size_t pos = (m_head + m_count) % m_capacity;
        if (m_count == m_capacity) {
            m_data[m_head] = value;
            m_head = (m_head + 1) % m_capacity;
            ++m_overrun;
            return true;
        }
        m_data[pos] = value;
        ++m_count;
        return true;
    }

    bool push_back(T&& value) {
        if (m_capacity == 0) return false;
        const std::size_t pos = (m_head + m_count) % m_capacity;
        if (m_count == m_capacity) {
            m_data[m_head] = std::move(value);
            m_head = (m_head + 1) % m_capacity;
            ++m_overrun;
            return true;
        }
        m_data[pos] = std::move(value);
        ++m_count;
        return true;
    }

    template <class... Args>
    bool emplace_back(Args&&... args) {
        return push_back(T(std::forward<Args>(args)...));
    }

    std::optional<T> pop_front() {
        if (m_count == 0) return std::nullopt;
        std::optional<T> result(std::move(m_data[m_head]));
        m_head = (m_head + 1) % m_capacity;
        --m_count;
        return result;
    }

    bool pop_front(T& out) {
        auto value = pop_front();
        if (!value) return false;
        out = std::move(*value);
        return true;
    }

    T& front() { return m_data[m_head]; }
    const T& front() const { return m_data[m_head]; }
    std::optional<T> try_front() const {
        if (m_count == 0) return std::nullopt;
        return std::optional<T>(m_data[m_head]);
    }

    std::size_t size() const { return m_count; }
    bool empty() const { return m_count == 0; }
    bool full() const { return m_count == m_capacity; }
    std::size_t capacity() const { return m_capacity; }

    std::size_t overrun_counter() const { return m_overrun; }
    void reset_overrun_counter() { m_overrun = 0; }

    void clear() {
        m_head = 0;
        m_count = 0;
    }

private:
    std::size_t       m_capacity;
    std::vector<T>    m_data;
    std::size_t       m_head = 0;
    std::size_t       m_count = 0;
    std::size_t       m_overrun = 0;
};
