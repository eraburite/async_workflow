#pragma once

#include <cstddef>
#include <cstdint>

namespace dagflow {

// 不可变的图级报告快照。wall/avg/max 单位均为微秒。
struct DagReport {
    std::size_t started = 0;
    std::size_t completed = 0;
    std::size_t failed = 0;
    std::size_t skipped = 0;

    int64_t totalRunUs = 0;
    int64_t maxRunUs = 0;
    int64_t wallUs = 0;

    std::size_t maxParallelism = 0;

    double avgRunUs() const {
        return started == 0 ? 0.0 : static_cast<double>(totalRunUs) / static_cast<double>(started);
    }

    // 与 UML 中长名一致的只读别名，方便外部按语义读取。
    std::size_t tasksStarted() const { return started; }
    std::size_t tasksCompleted() const { return completed; }
    std::size_t tasksFailed() const { return failed; }
    std::size_t tasksSkipped() const { return skipped; }
    int64_t wallTimeUs() const { return wallUs; }
};

}  // namespace dagflow
