#pragma once

#include <chrono>

namespace tpbase {

class Stopwatch {
public:
    using Clock = std::chrono::steady_clock;

    Stopwatch() : m_start(Clock::now()) {}

    void reset() { m_start = Clock::now(); }
    void Reset() { reset(); }

    double elapsedMs() const {
        return std::chrono::duration<double, std::milli>(Clock::now() - m_start).count();
    }
    double elapsedUs() const {
        return std::chrono::duration<double, std::micro>(Clock::now() - m_start).count();
    }
    double elapsedNs() const {
        return std::chrono::duration<double, std::nano>(Clock::now() - m_start).count();
    }
    double ElapsedMs() const { return elapsedMs(); }
    double ElapsedUs() const { return elapsedUs(); }

private:
    Clock::time_point m_start;
};

}  // namespace tpbase

using Stopwatch = tpbase::Stopwatch;
