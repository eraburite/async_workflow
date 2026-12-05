#pragma once

#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>

#include "dagflow/DagStatus.h"
#include "dagflow/DagTask.h"
#include "dagflow/TaskInterceptor.h"
#include "dagflow/monitor/DagDump.h"

namespace dagflow {

// 性能数据采集器：只生产拦截器，不侵入框架。多线程 execute 安全。
class TimingRecorder {
public:
    TimingRecorder() : m_stats(std::make_shared<Stats>()) {}

    TaskInterceptor interceptor() const {
        std::shared_ptr<Stats> stats = m_stats;
        TaskInterceptor result;
        result.beforeRun = [stats](const DagTask& task) {
            std::lock_guard<std::mutex> lock(stats->mutex);
            stats->starts[keyFor(task)] = std::chrono::steady_clock::now();
        };
        result.afterRun = [stats](const DagTask& task, const DagStatus&) {
            int64_t us = 0;
            {
                std::lock_guard<std::mutex> lock(stats->mutex);
                auto found = stats->starts.find(keyFor(task));
                if (found != stats->starts.end()) {
                    us = std::chrono::duration_cast<std::chrono::microseconds>(
                             std::chrono::steady_clock::now() - found->second)
                             .count();
                    stats->starts.erase(found);
                }
            }
            std::lock_guard<std::mutex> lock(stats->mutex);
            PerfInfo& info = stats->perf[task.name()];
            info.totalUs += us;
            ++info.count;
        };
        return result;
    }

    PerfMap snapshot() const {
        std::lock_guard<std::mutex> lock(m_stats->mutex);
        return m_stats->perf;
    }

    void reset() {
        std::lock_guard<std::mutex> lock(m_stats->mutex);
        m_stats->starts.clear();
        m_stats->perf.clear();
    }

private:
    struct Stats {
        std::mutex mutex;
        std::unordered_map<std::string, std::chrono::steady_clock::time_point> starts;
        PerfMap perf;
    };

    static std::string keyFor(const DagTask& task) {
        static std::hash<std::thread::id> hasher;
        return task.name() + "#" + std::to_string(hasher(std::this_thread::get_id()));
    }

    std::shared_ptr<Stats> m_stats;
};

}  // namespace dagflow
