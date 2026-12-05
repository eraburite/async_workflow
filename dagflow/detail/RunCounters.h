#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>

namespace dagflow {
namespace detail {

// 单次 execute 的原子计数器组。全部 relaxed 读 + CAS 峰值刷新。
class RunCounters {
public:
    void markStarted() { m_started.fetch_add(1, std::memory_order_relaxed); }

    void skip() { m_skipped.fetch_add(1, std::memory_order_relaxed); }

    void accumulate(int64_t us, bool ok) {
        m_totalRunUs.fetch_add(us, std::memory_order_relaxed);
        int64_t current = m_maxRunUs.load(std::memory_order_relaxed);
        while (us > current &&
               !m_maxRunUs.compare_exchange_weak(current, us, std::memory_order_relaxed)) {
        }
        if (ok) {
            m_completed.fetch_add(1, std::memory_order_relaxed);
        } else {
            m_failed.fetch_add(1, std::memory_order_relaxed);
        }
    }

    std::size_t started() const { return m_started.load(std::memory_order_relaxed); }
    std::size_t completed() const { return m_completed.load(std::memory_order_relaxed); }
    std::size_t failed() const { return m_failed.load(std::memory_order_relaxed); }
    std::size_t skipped() const { return m_skipped.load(std::memory_order_relaxed); }
    int64_t totalRunUs() const { return m_totalRunUs.load(std::memory_order_relaxed); }
    int64_t maxRunUs() const { return m_maxRunUs.load(std::memory_order_relaxed); }

private:
    std::atomic<std::size_t> m_started{0};
    std::atomic<std::size_t> m_completed{0};
    std::atomic<std::size_t> m_failed{0};
    std::atomic<std::size_t> m_skipped{0};
    std::atomic<int64_t> m_totalRunUs{0};
    std::atomic<int64_t> m_maxRunUs{0};
};

}  // namespace detail
}  // namespace dagflow
