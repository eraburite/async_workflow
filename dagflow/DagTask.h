#pragma once

#include <string>
#include <utility>
#include <vector>

#include "dagflow/IDagTask.h"

namespace dagflow {

// 元素级超时策略。
enum class TimeoutStrategy {
    AsError,         // 超时视为失败并中止后续调度（缺省）
    HoldByPipeline,  // 视同成功继续调度，但 execute 结束前等待后台收尾
    NoHold,          // 直接放行，后台自然结束
};

// 用户继承的主基类：任务契约 + 构图期数据。
// 不变式：不含任何调度期状态（剩余依赖数/完成标志在 DagScheduler::RunNode 中）。
class DagTask : public IDagTask {
public:
    ~DagTask() override = default;

    // 保持抽象：具体任务必须实现 run。
    DagStatus run(RunContext& ctx) override = 0;

    void addPredecessor(DagTask* dep) {
        if (dep == nullptr || dep == this) {
            return;
        }
        for (DagTask* existing : m_predecessors) {
            if (existing == dep) {
                return;
            }
        }
        m_predecessors.push_back(dep);
    }

    const std::vector<DagTask*>& predecessors() const { return m_predecessors; }

    DagTask& setTimeout(int ms, TimeoutStrategy strategy = TimeoutStrategy::AsError) {
        m_timeoutMs = ms > 0 ? ms : 0;
        m_timeoutStrategy = strategy;
        return *this;
    }

    int timeoutMs() const { return m_timeoutMs; }
    TimeoutStrategy timeoutStrategy() const { return m_timeoutStrategy; }

    std::string name() const { return m_name; }
    DagTask& setName(std::string name) {
        m_name = std::move(name);
        return *this;
    }

private:
    std::vector<DagTask*> m_predecessors;
    std::string m_name;
    int m_timeoutMs = 0;
    TimeoutStrategy m_timeoutStrategy = TimeoutStrategy::AsError;
};

// a 成为 b 的前驱：a >> b。返回 b 以便链式构图。
inline DagTask& operator>>(DagTask& a, DagTask& b) {
    b.addPredecessor(&a);
    return b;
}

// 与 operator>> 等价的命名形式，便于在模板/泛型代码中使用。
inline void depend(DagTask& from, DagTask& to) { to.addPredecessor(&from); }

}  // namespace dagflow
