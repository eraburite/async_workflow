#pragma once

// dagflow 唯一入口：三方只需 include "dagflow/DagFlow.h"。
// 内部按 接口层 / 实现层 / 组构件 / 监控 / 门面 分层，对消费方透明。

#include "dagflow/DagPipeline.h"
#include "dagflow/DagReport.h"
#include "dagflow/DagStatus.h"
#include "dagflow/DagTask.h"
#include "dagflow/IDagTask.h"
#include "dagflow/IPeriodicJob.h"
#include "dagflow/MessageQueue.h"
#include "dagflow/ParamStore.h"
#include "dagflow/PeriodicJob.h"
#include "dagflow/RunContext.h"
#include "dagflow/ScheduleMode.h"
#include "dagflow/TaskInterceptor.h"
#include "dagflow/monitor/DagAnalyzer.h"
#include "dagflow/monitor/DagDump.h"
#include "dagflow/monitor/TimingRecorder.h"
#include "dagflow/nodes/BarrierTask.h"
#include "dagflow/nodes/ChoiceTask.h"
#include "dagflow/nodes/PredicateTask.h"
#include "dagflow/nodes/SomeTask.h"
#include "dagflow/nodes/TaskGroup.h"

// detail/ 不保证跨版本兼容，这里仅为方便外部做高级定制而一并聚合。
#include "dagflow/detail/RunControl.h"
#include "dagflow/detail/RunCounters.h"
