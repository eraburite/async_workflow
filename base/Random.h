#pragma once

#include <algorithm>
#include <mutex>
#include <random>

namespace tpbase::random {

inline std::mt19937& Engine() {
    static std::mt19937 engine(std::random_device{}());
    return engine;
}

inline std::mutex& EngineMutex() {
    static std::mutex mutex;
    return mutex;
}

// 闭区间 [lo, hi]，参数顺序颠倒时自动交换。
inline int rangeInt(int lo, int hi) {
    if (lo > hi) {
        std::swap(lo, hi);
    }
    std::uniform_int_distribution<int> dist(lo, hi);
    std::lock_guard<std::mutex> lock(EngineMutex());
    return dist(Engine());
}

// [0, 1)
inline double uniform() {
    std::uniform_real_distribution<double> dist(0.0, 1.0);
    std::lock_guard<std::mutex> lock(EngineMutex());
    return dist(Engine());
}

}  // namespace tpbase::random
