#pragma once

#include <cstddef>
#include <cstdint>
#include <iosfwd>
#include <string>
#include <unordered_map>
#include <vector>

namespace dagflow {

class DagTask;

struct PerfInfo {
    int64_t totalUs = 0;
    std::size_t count = 0;
};

using PerfMap = std::unordered_map<std::string, PerfInfo>;

// Graphviz DOT 导出。TaskGroup 递归渲染为 subgraph cluster（仅离线路径使用）。
class DagDump {
public:
    static void toDot(const std::vector<DagTask*>& roots, std::ostream& os,
                      const PerfMap* perf = nullptr);
};

}  // namespace dagflow
