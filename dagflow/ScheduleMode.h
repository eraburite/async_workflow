#pragma once

namespace dagflow {

enum class ScheduleMode {
    Wave,     // 逐轮收集就绪节点，整轮收齐后再传播依赖
    Dynamic,  // 完成回调中立即递减后继计数并派发，无整轮同步点
};

}  // namespace dagflow
