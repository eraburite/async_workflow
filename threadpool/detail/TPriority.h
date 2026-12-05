#pragma once

#include <chrono>
#include <cstdint>

namespace tpdetail {

// 优先级号：数值越小优先级越高。
class TPriority {
public:
    using Clock = std::chrono::steady_clock;
    using Deadline = Clock::time_point;

    explicit TPriority(int value = 0, Deadline deadline = Deadline::max())
        : m_value(value), m_deadline(deadline) {}

    int value() const { return m_value; }
    void setValue(int value) { m_value = value; }
    Deadline deadline() const { return m_deadline; }
    void setDeadline(Deadline deadline) { m_deadline = deadline; }

    bool operator<(const TPriority& other) const {
        if (m_value != other.m_value) return m_value < other.m_value;
        return m_deadline > other.m_deadline;
    }
    bool operator>(const TPriority& other) const { return other < *this; }
    bool operator==(const TPriority& other) const {
        return m_value == other.m_value && m_deadline == other.m_deadline;
    }

private:
    int      m_value;
    Deadline m_deadline;
};

}  // namespace tpdetail
