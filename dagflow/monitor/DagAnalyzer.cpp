#include "dagflow/monitor/DagAnalyzer.h"

#include <algorithm>
#include <unordered_map>
#include <unordered_set>

#include "dagflow/DagTask.h"

namespace dagflow {
namespace {

struct Walk {
    std::unordered_map<DagTask*, int> state;  // 0 未访问 / 1 访问中 / 2 已完成
    std::unordered_map<DagTask*, std::size_t> level;
    std::unordered_set<DagTask*> visited;
    bool hasCycle = false;

    std::size_t visit(DagTask* task) {
        if (task == nullptr) {
            return 0;
        }
        auto it = state.find(task);
        if (it != state.end() && it->second == 2) {
            return level[task];
        }
        if (it != state.end() && it->second == 1) {
            hasCycle = true;  // 环防护：不再递归
            return 0;
        }

        state[task] = 1;
        std::size_t result = 0;
        for (DagTask* predecessor : task->predecessors()) {
            if (predecessor != nullptr) {
                result = std::max(result, visit(predecessor) + 1);
            }
        }
        state[task] = 2;
        level[task] = result;
        visited.insert(task);
        return result;
    }
};

}  // namespace

void DagAnalyzer::analyze(const std::vector<DagTask*>& roots, std::size_t& maxParallelism,
                          std::size_t& depth) {
    maxParallelism = 0;
    depth = 0;

    Walk walk;
    for (DagTask* root : roots) {
        (void)walk.visit(root);
    }

    std::unordered_map<std::size_t, std::size_t> width;
    for (DagTask* task : walk.visited) {
        std::size_t taskLevel = 0;
        auto found = walk.level.find(task);
        if (found != walk.level.end()) {
            taskLevel = found->second;
        }
        ++width[taskLevel];
    }

    for (const auto& entry : width) {
        maxParallelism = std::max(maxParallelism, entry.second);
        depth = std::max(depth, entry.first + 1);
    }
    // 有环时宽度无意义，但不让分析函数死循环或返回误导性的 0。
    if (walk.hasCycle) {
        maxParallelism = std::max(maxParallelism, std::size_t{1});
    }
}

}  // namespace dagflow
