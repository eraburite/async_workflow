#pragma once

#include <cstddef>
#include <vector>

namespace dagflow {

class DagTask;

// 静态结构分析：最长路径分层。O(V+E)，仅 execute 结束时调用一次。
class DagAnalyzer {
public:
    // 顶层图视角（组为单节点）。depth 输出层数，maxParallelism 输出最大层宽。
    static void analyze(const std::vector<DagTask*>& roots, std::size_t& maxParallelism,
                        std::size_t& depth);
};

}  // namespace dagflow
