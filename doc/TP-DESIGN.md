# 跨平台线程池项目设计书

> 版本：1.1｜语言：C++20｜构建：CMake 3.22+｜平台：Windows(MSVC2022)/Linux-WSL(GCC13)

---

## 1. 项目概览

### 1.1 目标

本项目实现一个**跨平台、策略可注入、可动态扩缩容、具备监控统计与灵活日志**的高性能线程池，供三方通过一个头文件 `ThreadPool.h` 快速接入使用。

### 1.2 核心特性

| 特性 | 说明 |
| --- | --- |
| 策略注入 | 任务分派（轮询/哈希条带化/最少任务优先）、调度（FIFO/LIFO/优先队列/环形缓冲区）、扩缩容策略均可外部注入，`nullptr` 使用内置默认 |
| 工作窃取 | 固定线程维护私有队列，空闲时从邻居窃取任务，降低中央队列争用 |
| 动态伸缩 | 监控线程按负载快照评估扩/缩容；动态线程按存活期回收；固定线程异常消亡自动补充（**前提是 `EnableMonitor=true`**——补充与回收都在监控线程里做；`Default`/`CpuBound`/`SingleThreaded` 预设默认关闭监控，`IoBound`/`HighThroughput`/`LowLatency` 开启监控） |
| 任务级异常隔离 | 任务异常经 `future` 传递，不使线程/进程崩溃；支持任务协作式取消 |
| 监控统计 | 任务成功/失败/取消计数、执行耗时、排队等待耗时，支持回调上报；线程/队列水位仅通过 `ThreadPoolContext` 供策略使用 |
| 日志系统 | 仿 Android `LOGT/D/I/W/E/C`；`TP_ENABLE_SPDLOG` 默认 ON 时用 spdlog（彩色控制台+滚动文件），缺头文件或关闭时回退 `printf` |
| 跨平台 | CPU 亲和性/优先级按平台拆分源文件由 CMake 选择；编译期分支预测宏由 CMake 注入 |
| 退出策略 | 立即/停止接收并清空/优雅等待存量任务，三种模式 |

### 1.3 第三方依赖（`external/`，脚本下载，不提交二进制）

| 依赖 | 版本 | 用途 | 说明 |
| --- | --- | --- | --- |
| GoogleTest | 1.18.0 | 单元测试 | 静态库 |
| Google Benchmark | 1.10.0 | 性能基准 | 静态库 |
| spdlog | 1.15.3 | 日志（可选） | header-only，`__has_include` 探测 |

---

## 2. 代码目录结构

> 工程级的完整目录树（含 base/dagflow/coroio）以根 [README.md](../README.md) 为准，本节只展开 threadpool。

```
async_workflow_dev/
├── CMakeLists.txt                    # 根构建：四个同级职责目录 (base→threadpool→dagflow/coroio)
│                                     # 单一 include 根 + install/EXPORT（选项 TP_INSTALL/TP_PACKAGE_VERSION）
│                                     # TP_ENABLE_SPDLOG 现由 base 定义
├── threadpool/                       # 线程池库本体（根=门面+接口；strategies/=策略实现集；detail/=内部）
│   ├── ThreadPool.h/.cpp             # 门面：SubmitJob/Shutdown/GetStatistics/SetStatisticsCallback...
│   ├── ThreadPoolConfig.h/.cpp       # 配置(流式setter+只读getter)+内置预设+快照结构
│   ├── IDispatchStrategy.h           # ──纯虚接口（三方扩展点）
│   ├── ISchedulingStrategy.h         # 调度策略（公共队列）
│   ├── IScalingStrategy.h            # 扩缩容策略
│   ├── IThreadPoolMediator.h         # 线程↔池中介（取任务/取同伴）
│   ├── ITaskForwardProxy.h           # 任务状态+执行代理
│   ├── IThreadVisitor.h              # 线程访问者（亲和性/优先级）
│   ├── WorkerSnapshot.h              # 维测快照类型（WorkerActivity/WorkerSnapshot/WorkerProbe）
│   ├── strategies/                   # ──策略实现（对外但成套，每类.h+.cpp）
│   │   ├── RoundRobinStrategy.*      # 轮询分派
│   │   ├── HashStripingStrategy.*    # 哈希条带化分派
│   │   ├── LeastLoadStrategy.*       # 最少任务优先
│   │   ├── DefaultSchedulingStrategy.*  # FIFO（默认）
│   │   ├── LifoSchedulingStrategy.*  # LIFO
│   │   ├── PrioritySchedulingStrategy.*  # 优先队列
│   │   ├── RingBufferSchedulingStrategy.*  # 环形缓冲区
│   │   └── DefaultScalingStrategy.*  # 默认扩缩容
│   └── detail/                       # ──实现细节：不进门面、不保证跨版本兼容
│                                     # （与strategies/的分界：策略是用户会挑的，detail不会）
│       ├── MyTask.h                  # 任务载体（状态机+优先级+异常）
│       ├── TPriority.h               # 优先级号（仅服务MyTask）
│       ├── LivedThreadBase.h/.cpp    # 线程基类（生命周期/执行循环）
│       ├── StableThread.h/.cpp       # 固定线程（私有队列+窃取）
│       └── VariableThread.h/.cpp     # 动态线程（公共队列优先，辅助队列预留）
├── base/                             # 通用基础设施库（tpbase）：13个单件头全对外，无detail/
│   ├── queue/                        # 线程安全容器族（本模块是主要消费方）：ThreadSafeDeQueue/
│   │                                 # TPriorityQueue/CircularQueue/TRingBufferQueue
│   └── platform/                     # 只有.cpp（平台差异由接口头屏蔽）：EventPump_*、ThreadAffinity_*
│                                     # 详见doc/BASE-DESIGN.md；打包见doc/PACKAGING.md
├── examples/                         # 示例
│   ├── threadpool_basic.cpp          # 并行累加（目标threadpool_basic）
│   ├── threadpool_visitor.cpp        # 亲和性/优先级访问者
│   ├── threadpool_strategies.cpp     # 策略+日志回调
│   ├── threadpool_mandelbrot.cpp     # Mandelbrot分形（迁移）
│   ├── threadpool_mergesort.cpp      # 并行归并排序（迁移）
│   ├── threadpool_monitor.cpp        # 监控统计+spdlog
│   └── integration_async_io.cpp      # 跨模块集成示例（dagflow编排+coroio协程+本模块双池）
├── tests/threadpool_test.cpp         # gtest（30用例，逐条说明见doc/TESTS.md§2）
├── benchmarks/threadpool_bench.cpp   # google benchmark
└── external/                         # 第三方依赖（脚本生成，gitignore）
    ├── include/                      # (gtest/benchmark/spdlog；spdlog为header-only，无gmock)
    ├── lib/                          # (.lib/.a)
    ├── build_linux_deps.sh
    └── build_windows_deps.bat
```

---

## 3. 整体分层架构与关键设计思想

### 3.1 分层架构

```
┌─────────────────────────────────────────────────────────┐
│ 门面层 ThreadPool(SubmitJob/Shutdown/GetStatistics)     │
├─────────────────────────────────────────────────────────┤
│ 接口层 IDispatchStrategy/ISchedulingStrategy/           │
│ IScalingStrategy/IThreadPoolMediator/                   │
│ ITaskForwardProxy/IThreadVisitor                        │
├─────────────────────────────────────────────────────────┤
│ 策略层 RoundRobin/HashStriping/LeastLoad/FIFO/          │
│ LIFO/Priority/RingBuffer/DefaultScaling                 │
├─────────────────────────────────────────────────────────┤
│ 核心层 Impl/MyTask/LivedThreadBase/StableThread         │
│ /VariableThread/MonitorLoop                             │
├─────────────────────────────────────────────────────────┤
│ 队列层 base/queue/：ThreadSafeDeQueue/                   │
│ TPriorityQueue/CircularQueue/TRingBufferQueue           │
├─────────────────────────────────────────────────────────┤
│ 工具层 TPriority（池私有）＋base/通用基础设施：          │
│ Log/TSynchronize/LifetimeGuard/                         │
│ CompilerHints/ThreadAffinity                            │
└─────────────────────────────────────────────────────────┘
```

**依赖方向自上而下**：门面→接口→策略/核心→队列/工具。接口层只依赖 `ThreadPoolConfig.h`（前向声明），策略实现层依赖接口+队列；核心层依赖接口+队列+工具；工具层互相无循环依赖（`ThreadPoolConfig` 预设实现下沉到 `.cpp` 以规避策略头文件循环包含）。

### 3.2 任务类设计

- **`MyTask`**（`threadpool/detail/MyTask.h`）是任务的最终载体，持有：
  - `std::function<bool(MyTask*)> m_callable`——真正的执行体（返回 `false` 表示任务已被取消/未执行）；
  - `std::function<void(std::exception_ptr)> m_exceptionHandler`——异常处理器；
  - `std::atomic<MyTaskState>` 状态机：`ePending→eRunning→eCompleted/eCancelled/eFailed`；
  - `std::unique_ptr<TPriority> m_priority`——优先级对象（构造时创建，始终非空，不存在用 `nullptr` 表示最高的约定）；
  - `m_deadline`——到期时间（优先级相等时的 tie-break）。
- 状态转换全部用**CAS**，保证并发安全：
  - `Execute()`：`ePending→eRunning`，CAS 失败返回 `false`（已取消/非 pending 的任务不再执行体）；
  - `Cancel()`：`ePending/eRunning→eCancelled`；
  - `SetCompleted()`：`eRunning→eCompleted`，**返回 bool**（若已被取消返回 `false`）。
- `operator<`/`operator>` 为**严格弱序**：先比优先级（数值小者更高），优先级相等再比 `deadline`。

### 3.3 策略注入

三类策略均为纯虚接口，`ThreadPoolConfig` 持 `std::shared_ptr<...>`，`nullptr` 时由 `Impl::Initialize` 注入内置默认：

- **分派** `IDispatchStrategy::GetTargetIndex(routingKey,ctx)`——决定任务投递到哪个固定线程私有队列；返回 `-1` 落公共队列。`NeedsContext()` 声明是否需要完整快照，轮询/哈希返回 `false` 跳过快照构建（热路径优化）。
- **调度** `ISchedulingStrategy`——公共队列的 Push/Pop/Size/Empty/Clear/Stop，`Pop(timeout)` 支持阻塞 (负)/非阻塞 (0)/限时 (正)。
- **扩缩容** `IScalingStrategy::Evaluate(ctx,threshold)`——返回 `eNone/eExpand/eShrink`。

### 3.4 队列设计

- **两级队列**：公共队列（`ISchedulingStrategy`，所有线程共享）+ 每个固定线程的**私有队列**（按优先级分桶 `ThreadSafeDeQueue<MyTask,TSpinLock>`）。
- **工作窃取**：`StableThread` 通过 `IThreadPoolMediator` 获取邻居（弱引用 `weak_ptr`，避免引用环），空闲时从邻居私有队列**队尾** `try_pop_back` 窃取，减少中央争用。
- 容器复用（全在 `base/queue/`，本模块不定义容器）：`ThreadSafeDeQueue`（FIFO/LIFO/窃取）、`TPriorityQueue`（优先队列）、`CircularQueue`+`TRingBufferQueue`（环形缓冲）。注意三态：`push` 满则阻塞、`push_or_replace` 覆盖最旧、`push_or_discard` 丢弃新元素；`RingBufferSchedulingStrategy` 用的是 `push_or_replace`，即调度语义上的"丢最旧"。

### 3.5 异常处理

- 任务执行统一走 `MyTask::Execute` 的 `try/catch`：异常被捕获后置 `eFailed`，并调用 `m_exceptionHandler`。
- `dispatchException` 将 `exception_ptr` 写入 `std::promise`，提交方 `future.get()` 收到异常；**单任务失败不影响线程与进程**。
- 取消语义：`dispatchExecute` 返回 `bool`，`false`（执行中被取消）时写入“cancelled”异常并计入取消统计。
- `LifetimeGuard` 保证线程退出时的清理回调异常不外泄（仅 `LOGE`）。

### 3.6 动态伸缩与关停

- **监控线程**（`MonitorLoop`，`EnableMonitor=true` 时启动）：按 `CheckScalingTimeInterval` 周期采集 `ThreadPoolContext` 快照，调用扩缩容策略，执行 `ExecuteExpansion`/`ExecuteShrinkage`。
- **扩容**：创建 `VariableThread`，总量不超过 `maxThreadNum`。动态线程**公共队列优先**：先非阻塞取公共队列 `GetPrimaryQueueTask(task,0)`，空闲时再 1ms 限时取辅助队列 `GetSecondaryQueueTask(task,1)`（保留空闲退避）。辅助队列 `m_longQueue` **当前无写入方**（`SubmitJob` 的 `int priority` 只存不判），属预留接缝；若公共队列持续有任务，辅助任务会被延迟——这是"公共优先"的预期取舍。
- **缩容/回收**：`ExecuteShrinkage` 从尾部标记退出；`ReclaimVariableThreads` 用 `VariableThread::CanBeShutdown` 回收——判定为 `lifetime<=0 || IsStopping() || IsDead()`。**必须纳入 `IsDead()`（`eStopped`）**：`RequestStop` 后线程退出置 `eStopped`，否则该线程永远留在 `m_variableThreads` 成为僵尸、虚高线程数并阻止后续缩容。`VariableThreadLifetime` 默认 50。
- **固定线程补充**：`ReclaimDeadStableThreads` 检测 `IsDead()` 的固定线程并重建（保持 `minThreadNum` 容量）。
- **关停流程**（`Shutdown`）：`RequestStop()→StopQueue()→Wake()→Join()`。`StableThread::StopQueue()` 对私有队列置 stopped 并唤醒——**只 notify 不置 stopped 不可靠**：等待谓词 `m_stopped||!empty` 的 `m_stopped` 恒 false，worker 只能靠超时兜底，在 MSVC 通用 `condition_variable_any` 下偶发不再返回导致 `Join` 永久阻塞。

### 3.7 统计监测

- `ThreadPoolStatistics` 快照：`totalSubmitted/Completed/Failed/Cancelled`、执行耗时（累计/峰值）、排队等待耗时（累计/峰值）；附 `AvgExecutionTimeUs()/AvgWaitTimeUs()`。线程/队列水位不进统计快照，仅通过 `ThreadPoolContext` 供策略使用。
- 计数用**原子变量 + CAS 峰值更新**，无锁；`GetStatistics()` 采集快照；统计回调两处入口均可设置——门面 `ThreadPool::SetStatisticsCallback` 与 `ThreadPoolConfig::SetStatisticsCallback`，门面显式设置优先（否则 `Impl::Initialize` 采用 config 中的回调），由监控线程周期回调供外部上报；监控线程同时 `LOGI` 输出统计摘要。

### 3.8 性能加速

- 私有队列 + 工作窃取降低中央锁竞争；哈希条带化保证同键任务局部性。
- 短临界区用 `TSpinLock`；`TSemaphore` 用条件变量阻塞（空闲线程不忙等）。
- `LIKELY/UNLIKELY` 分支预测（CMake 按编译器注入 `TP_COMPILER_MSVC`）。
- 热路径 `GetTargetIndex` 懒构建上下文（`NeedsContext()`）；日志级别过滤前置（一次原子读）。
- 日志无 `std::string` 拼接/堆分配（固定栈缓冲 + 单次输出）。

### 3.9 跨平台

- **平台宏隔离到 CMake**：CPU 亲和性拆成 `base/platform/ThreadAffinity_win.cpp`/`ThreadAffinity_posix.cpp`，由 `base/CMakeLists.txt` `if(WIN32)` 选择编译；编译期 `LIKELY/UNLIKELY` 由 `TP_COMPILER_MSVC=0/1`（base 上 PUBLIC 注入）展开，源码不出现 `#if defined(_WIN32)`。
- 日志 spdlog 由 `TP_ENABLE_SPDLOG`（CMake 选项，默认 ON）+ `__has_include` 双开关，无 spdlog 自动回退 `printf`。

### 3.10 维测：worker 状态快照与停滞巡检

把调试期"打印阶段/迭代"的临时手段整理为正式、低开销能力（CHANGELOG §5）：

- **公共头** `threadpool/WorkerSnapshot.h`：`enum class WorkerActivity{init,take-own,take-common,steal,wait,execute,shared-pop,scan,exit}`；`struct WorkerSnapshot{name,status,activity,iterations,tasks,idleUs;Describe()}`。
- **公共探针** `LivedThreadBase`（固定/动态线程共同基类）：热路径 `SetActivity/NoteLoopIteration/NoteTaskExecuted`，每次 1~3 次 relaxed 原子写、无锁无格式化；采集 `ProbeSnapshot()` 在调用方线程拼装字符串；停滞 `ReportStallIfNeeded(now)` 仅当活动非 `execute`（长任务属正常）且超过阈值无循环进展时，输出一行 WARN 快照，同一停滞窗口只报一次。阈值默认 3000ms，环境变量 `TP_STALL_WARN_MS` 覆盖。
- **埋点覆盖**：`StableThread::Loop`（take-own/take-common/steal/wait/execute/exit）、`VariableThread::Loop`（shared-pop/take-common/execute/exit）、监控线程（wait/scan，独立探针随快照汇报）。
- **公共 API**：`ThreadPool::ThreadStates()/DumpThreadStates(os)/LogThreadStates(reason)`。监控线程每轮对全部 worker 巡检（需 `EnableMonitor=true`）；未开监控的池用手动 `LogThreadStates` 入口。

---

## 4. 各类详细设计

### 4.1 ThreadPool（门面，`ThreadPool.h`）

- **职责**：对三方提供单一入口，内部 `pimpl` 隔离实现：公开头只有 `class Impl;` 前置声明与 `std::unique_ptr<Impl> m_Impl`，`Impl` 的完整定义、成员布局和实现专用 include 都在 `ThreadPool.cpp`；模板提交路径经私有非模板 `EnqueueTask` 转发，不依赖不完整类型。
- **接口**：
  - `SubmitJob(routingKey,priority,timeout,f,args...)->std::future<ReturnType>`：模板封装任务，内部用 `threadpool_detail` 命名空间的模板类 `TaskProxy<R,Fn>`（继承 `ITaskForwardProxy`）绑定 `std::promise`，`dispatchExecute` 返回 bool 表达成功/取消。
  - `Flush()` 丢弃未执行任务；`ForeachThread(visitor)` 对每个固定线程应用访问者；`Shutdown(mode)` 按退出策略关闭；`GetStatistics()`；`SetStatisticsCallback(cb)`。
  - 维测（见§3.10）：`ThreadStates()->std::vector<WorkerSnapshot>`、`DumpThreadStates(os)`、`LogThreadStates(reason=nullptr)`。
- 静态方法 `IsCurrentTaskCancelled()`/`CancelCurrentTask()`（基于 `thread_local` 当前任务指针）支持任务协作式取消。
- 另有两个公开构造（均按值接收 `ThreadPoolConfig`）：`ThreadPool(ThreadPoolConfig cfg = {})` 与 `ThreadPool(ThreadPoolConfig cfg, onThreadStart, onThreadStop = {})`——后一个用于在 worker 线程启动/退出时挂钩子（例如在线程内设置名字、注册到外部监控）。

### 4.2 ThreadPoolConfig（`ThreadPoolConfig.h/.cpp`）

- 流式 setter + 只读 getter（**无 `friend`，封装良好**）。
- **默认值**（写在 `ThreadPoolConfig.h` 的成员初始值里，预设只覆盖其中一部分）：

| 配置项 | 默认值 | 说明 |
| --- | --- | --- |
| `minThreadNum`/`maxThreadNum` | `1`/`hardware_concurrency()` | 固定线程数/扩容上限 |
| `queueSize` | `1024` | 公共队列容量 |
| `primaryQueueThreshold` | `0` | 公共队列水位阈值（0=不按水位扩容） |
| `privateQueueNum` | `0`（`EnablePrivateQueue(n)` 置 n） | 每线程私有队列数 |
| `taskStealRange` | `3` | 窃取范围，0=关闭窃取 |
| `idleCycleThreshold` | `0` | 空转次数阈值，超出后进入限时等待 |
| `waitTimeout` | `5ms` | 进入等待后的单次等待时长（`StableThread::Wait` 使用） |
| `variableThreadLifetime` | `50` | 动态线程存活调度次数 |
| `enableMonitor` | `true` | 监控/扩缩容/死亡固定线程补充的总开关 |
| `checkScalingTimeInterval` | `5000ms` | 监控扫描间隔 |
| `shutdownMode` | `eGraceful` | 退出策略 |
| 三个策略指针 | `nullptr` | 由 `ThreadPool::Impl` 注入轮询 + FIFO |

- 内置预设（`ThreadPoolConfig.cpp`，规避头文件循环）：`Default`、`IoBound`（2×动态）、`SingleThreaded`、`HighThroughput`（2×动态 + 监控 20ms）**只设边界/队列/监控**；分派与调度策略为 `nullptr`，由 `ThreadPool::Impl` 在构造时注入 `RoundRobinStrategy` + `DefaultSchedulingStrategy`（FIFO）（`ThreadPool.cpp` 的 Impl 构造）。显式覆写策略的是 `CpuBound`（LeastLoad）与 `LowLatency`（HashStriping + `TaskStealRange(1)` + `EnableMonitor(true)` + `WaitTimeout(1ms)` + `CheckScalingTimeInterval(10ms)`）。

### 4.3 快照结构

- `ThreadPoolContext`：策略输入（线程边界/活跃数/私有队列积压/公共队列积压/长耗时队列积压）。
- `ThreadPoolStatistics`：统计输出（见 3.7）。

### 4.4 LivedThreadBase/StableThread/VariableThread

- **LivedThreadBase**：封装 `std::thread` 生命周期；`Setup` 启动线程，`Run` 主循环（`eInit→eRunning` CAS，避免启动前已收到停止信号时覆盖）；类内无 `ExecuteTask` 方法，执行耗时由 `StableThread::Loop`/`VariableThread::Loop` 在调用 `task->Execute()` 前后局部计时并回调 `OnTaskFinished`；`Join` 在释放所有权前 join，保证窃取安全。
- **StableThread**：固定线程，持有按优先级分桶的私有队列数组 + `TSemaphore`；`GetOwnerTask`(私有)→`GetCommonTask`(公共)→`StealTask`(窃取)三级取任务；窃取拓扑用 `weak_ptr` 存邻居避免引用环。
- **VariableThread**：动态线程，公共队列优先（0ms 非阻塞）、空闲再 1ms 限时取辅助队列（无写入方，预留接缝）；`CanBeShutdown = lifetime<=0 || IsStopping() || IsDead()`，按存活调度次数或停止/死亡回收。

### 4.5 接口类

| 接口 | 关键方法 | 目的 |
| --- | --- | --- |
| `IDispatchStrategy` | `GetTargetIndex`/`UpdateCandidates`/`ShufflePriority`/`NeedsContext` | 分派 |
| `ISchedulingStrategy` | `Push/Pop/Size/Empty/Clear/Stop` | 公共队列调度 |
| `IScalingStrategy` | `Evaluate` | 扩缩容 |
| `IThreadPoolMediator` | `GetThreadPeerCount`/`GetThreadPeerById`/`GetPrimaryQueueTask`/`GetSecondaryQueueTask` | 线程↔池中介 |
| `ITaskForwardProxy` | `dispatchExecute`(bool)/`dispatchException` | 任务执行代理 |
| `IThreadVisitor` | `VisitorStableThread`/`VisitorVariableThread` | 亲和性/优先级扩展。`ForeachThread(IThreadVisitor&)` 同时遍历固定与动态线程：固定线程调用 `StableThread::ApplyVisitor` → `VisitorStableThread`，动态线程调用 `VariableThread::ApplyVisitor` → `VisitorVariableThread`，两个回调均可达 |

### 4.6 队列容器（`base/queue/`，threadpool 只消费不持有定义）

四个容器都是纯模板、参数化于 `T/Compare/Lock`，不含任何池概念，故住在 base 的成套容器族里：本模块的调度策略与 `StableThread` 各持有一个，按并发形态挑：公共队列要优先级→`TPriorityQueue`；每线程私有队列要窃取→`ThreadSafeDeQueue`；环形缓冲策略→`TRingBufferQueue`。

| 头文件 | 类名 | 底层 | 线程安全 | 用途 |
| --- | --- | --- | --- | --- |
| `base/queue/CircularQueue.h` | `CircularQueue` | `std::vector` 环形 | 否 | 环形缓冲基元 |
| `base/queue/ThreadSafeDeQueue.h` | `ThreadSafeDeQueue<T,Lock>` | `std::deque`+`Lock`+`condition_variable_any` | 是 | FIFO/LIFO/工作窃取 |
| `base/queue/TPriorityQueue.h` | `TPriorityQueue<T,Compare,Lock,CV>` | `std::priority_queue`+`Lock` | 是 | 优先级调度 |
| `base/queue/TRingBufferQueue.h` | `TRingBufferQueue<T,Lock,CV>` | `CircularQueue`+`Lock`+双条件变量 | 是 | 有界环形（满则阻塞/覆盖/丢弃三态） |

### 4.7 工具

- **Log**：`tplog` 命名空间+宏 `LOGT/LOGD/LOGI/LOGW/LOGE/LOGC`（含 `__FILE__/__LINE__/__func__`）；`InitializeLogging` 初始化 spdlog；`SetSink/SetLevel`；spdlog 与 printf 双实现，固定栈缓冲、单次输出。
- **TSynchronize/LifetimeGuard/CompilerHints/ThreadAffinity/`queue/*`**：已上移至 `base/`（日志、同步原语、作用域守卫、分支预测宏、亲和性、线程安全容器族），threadpool 经 `target_link_libraries(threadpool PUBLIC tpbase)` 使用；细节与判据见 `doc/BASE-DESIGN.md`。
- **TPriority**：优先级号（数值越小越高）——仍属线程池私有类型，留在 `threadpool/`。

---

## 5. UML 类图与时序图

> 采用 Mermaid 语法，在 GitHub/VS Code (Markdown Preview) 等支持 Mermaid 的查看器中渲染。

### 5.1 核心类图

```mermaid
classDiagram
    class ThreadPool {
        -unique_ptr~Impl~ m_Impl
        +SubmitJob(...) future
        +Shutdown(mode)
        +Flush()
        +ForeachThread(visitor)
        +GetStatistics() ThreadPoolStatistics
        +SetStatisticsCallback(cb)
        +IsCurrentTaskCancelled()$ bool
        +CancelCurrentTask()$ bool
    }
    class Impl {
        -ThreadPoolConfig m_config
        -vector~StableThreadPtr~ m_stableThreads
        -list~VariableThreadPtr~ m_variableThreads
        -shared_ptr~IDispatchStrategy~ m_dispatch
        -shared_ptr~ISchedulingStrategy~ m_primaryQueue
        -shared_ptr~IScalingStrategy~ m_scaling
        -ThreadSafeDeQueue~TaskPtr~ m_longQueue
        +Initialize()
        +Finalize(mode)
        +EnqueueTask(callable,handler,key,prio,timeout)
        +MonitorLoop()
        +BuildContext()
        +ExecuteExpansion()
        +ExecuteShrinkage()
        +ReclaimVariableThreads()
        +ReclaimDeadStableThreads()
        +GetStatistics()
        +OnTaskStarted()
        +OnTaskFinished(task,execUs,waitUs)
    }
    class LivedThreadBase {
        #thread m_thread
        #atomic~ThreadStatus~ m_status
        #WorkerProbe m_probe
        +Setup()
        +Run()
        +RequestStop()
        +Join()
        +NativeHandle()
        +SetActivity()
        +NoteLoopIteration()
        +ProbeSnapshot()
    }
    class StableThread {
        -FIFOSchedulerType* m_pSchedulers
        -TSemaphore m_semaphore
        +ProcessTask()
        +StealTask()
        +GetOwnerTask()
        +CommitTask()
    }
    class VariableThread {
        -atomic~int~ m_lifeTime
        +ProcessTask()
        +CanBeShutdown()
    }
    class MyTask {
        -function m_callable
        -function m_exceptionHandler
        -atomic~MyTaskState~ m_taskState
        +Execute()
        +Cancel()
        +SetCompleted()
    }
    ThreadPool *-- Impl : pimpl(组合)
    Impl *-- StableThread : 固定线程(组合)
    Impl *-- VariableThread : 动态线程(组合)
    StableThread --|> LivedThreadBase : 继承
    VariableThread --|> LivedThreadBase : 继承
    StableThread ..> MyTask : 执行
    VariableThread ..> MyTask : 执行
```

> 图中 `Impl` 仅表示 `.cpp` 内部的组合关系；公开头不暴露其定义或成员布局。

### 5.2 策略体系类图

```mermaid
classDiagram
    class IDispatchStrategy {
        <<interface>>
        +UpdateCandidates(indices)
        +ShufflePriority(index)
        +GetTargetIndex(key,ctx) int
        +NeedsContext() bool
    }
    class ISchedulingStrategy {
        <<interface>>
        +Push(task)
        +Pop(task,timeout) bool
        +Size() size_t
        +Empty() bool
        +Clear()
        +Stop()
    }
    class IScalingStrategy {
        <<interface>>
        +Evaluate(ctx,threshold) ScalingAction
    }
    class RoundRobinStrategy
    class HashStripingStrategy
    class LeastLoadStrategy
    class DefaultSchedulingStrategy
    class LifoSchedulingStrategy
    class PrioritySchedulingStrategy
    class RingBufferSchedulingStrategy
    class DefaultScalingStrategy
    RoundRobinStrategy ..|> IDispatchStrategy
    HashStripingStrategy ..|> IDispatchStrategy
    LeastLoadStrategy ..|> IDispatchStrategy
    DefaultSchedulingStrategy ..|> ISchedulingStrategy
    LifoSchedulingStrategy ..|> ISchedulingStrategy
    PrioritySchedulingStrategy ..|> ISchedulingStrategy
    RingBufferSchedulingStrategy ..|> ISchedulingStrategy
    DefaultScalingStrategy ..|> IScalingStrategy
```

### 5.3 队列容器类图

```mermaid
classDiagram
    class CircularQueue {
        +push_back(item)
        +pop_front()
        +front()
        +size()
        +empty()
        +full()
        +overrun_counter()
    }
    class ThreadSafeDeQueue {
        +push_back(item)
        +push_front(item)
        +pop_front()
        +try_pop_front()
        +try_pop_back()
    }
    class TPriorityQueue {
        +push(item)
        +pop()
        +try_pop()
    }
    class TRingBufferQueue {
        +push(item)
        +push_or_replace(item)
        +try_pop()
        +overrun_counter()
    }
    TRingBufferQueue *-- CircularQueue : 组合
```

### 5.4 任务提交与执行时序图

```mermaid
sequenceDiagram
    participant C as 调用方
    participant TP as ThreadPool
    participant Impl as Impl
    participant S as IDispatchStrategy
    participant ST as StableThread
    participant MT as MyTask
    participant P as std::promise
    C->>TP:SubmitJob(key,prio,timeout,f,args...)
    TP->>TP:创建 TaskProxy 并绑定 promise
    TP->>Impl:EnqueueTask(callable,handler,key,prio,timeout)
    Impl->>Impl:构造 MyTask(callable,exceptionHandler)
    Impl->>Impl:m_submitted++（统计）
    Impl->>S:GetTargetIndex(key,ctx)
    S-->>Impl:目标线程索引 idx
    alt idx>=0（且在固定线程范围内）
        Impl->>ST:CommitTask(task,idx)
        ST->>ST:入私有队列 + 信号量 signal
    else idx<0
        Impl->>Impl:主队列 Push
    end
    ST->>ST:ProcessTask()取到任务
    ST->>MT:Execute()
    MT->>MT:CAS ePending->eRunning
    MT->>TP:callable->dispatchExecute(context)
    TP->>P:set_value(result)
    ST->>Impl:OnTaskFinished(task,execUs,waitUs)（state=eCompleted→m_completed++）
    C->>C:future.get()返回结果
```

### 5.5 任务异常处理时序图

```mermaid
sequenceDiagram
    participant ST as StableThread
    participant MT as MyTask
    participant TP as TaskProxy
    participant Impl as Impl
    participant P as std::promise
    participant C as 调用方
    ST->>MT:Execute()
    MT->>MT:CAS ePending->eRunning
    MT->>TP:callable->dispatchExecute()
    TP->>TP:m_task()抛出异常
    TP-->>MT:异常向上传播
    MT->>MT:catch(...)置状态 eFailed
    MT->>TP:exceptionHandler(eptr)->dispatchException(eptr)
    TP->>P:set_exception(eptr)
    Impl->>Impl:OnTaskFinished()（state=eFailed→m_failed++）
    C->>C:future.get()抛出异常
```

### 5.6 动态扩缩容时序图

```mermaid
sequenceDiagram
    participant M as MonitorLoop(监控线程)
    participant Impl as Impl
    participant SS as IScalingStrategy
    participant VT as VariableThread
    loop 每 CheckScalingTimeInterval
        M->>Impl:BuildContext()采集快照
        M->>SS:Evaluate(ctx,threshold)
        SS-->>M:eExpand/eShrink/eNone
        alt eExpand 或线程全忙
            M->>Impl:ExecuteExpansion()
            Impl->>VT:创建 VariableThread
        else eShrink
            M->>Impl:ExecuteShrinkage()
            Impl->>VT:RequestStop()
        end
        M->>Impl:ReclaimVariableThreads()
        M->>Impl:ReclaimDeadStableThreads()
        M->>Impl:GetStatistics()->回调 + LOGI
    end
```

### 5.7 优雅退出时序图

```mermaid
sequenceDiagram
    participant C as 调用方
    participant TP as ThreadPool
    participant Impl as Impl
    participant ST as StableThread
    C->>TP:Shutdown(eGraceful)
    TP->>Impl:TerminateMonitor()
    TP->>Impl:Finalize(eGraceful)
    Impl->>Impl:m_acceptingJobs=false
    Impl->>Impl:WaitForDrain()等待队列排空
    Impl->>Impl:StopAllThreads()
    Impl->>ST:RequestStop()（置 eStopping + signal）
    ST->>ST:Run 循环检测 eStopping->break
    Impl->>ST:Join()（等待线程退出）
    Impl->>Impl:释放线程所有权
    TP-->>C:退出完成
```

---

## 附：关键设计取舍

1. **friend 去除**：`ThreadPoolConfig` 字段私有 + getter，`StableThread/VariableThread/Impl` 通过 getter 访问，降低耦合。
2. **窃取用 `weak_ptr`**：避免线程间 `shared_ptr` 相互引用成环导致无法析构/join。
3. **先 join 再释放所有权**：`StopAllThreads` 先 `RequestStop` 再 `Join` 再 `clear`，防止一个 worker 析构仍被同伴引用的对象。
4. **线程启动竞态**：`Run` 用 `eInit→eRunning` CAS，避免启动前已下发停止信号被 `eRunning` 覆盖导致忙等。
5. **预设下沉 `.cpp`**：`ThreadPoolConfig` 预设需实例化策略，放 `.cpp` 避免 `ThreadPoolConfig.h→strategies→interfaces→ThreadPoolConfig.h` 循环。

**spdlog 可选**：`TP_ENABLE_SPDLOG`（宏）+ `__has_include` 双保险，无依赖也编译。

---

- `../README.md`——工程总览与权威目录树（四层职责、角色目录判据）

## 相关模块

- **打包部署**：`cmake --install` 后 `find_package(async_workflow_dev)` 取 `Tp::*` 目标，见 [PACKAGING.md](PACKAGING.md)。
- **base**（通用基础设施：日志、同步原语、线程安全容器、亲和性、事件唤醒）：本线程池 `target_link_libraries(threadpool PUBLIC tpbase)`，设计文档见 [BASE-DESIGN.md](BASE-DESIGN.md)。
- **dagflow**（DAG 计算调度框架，以本线程池为执行引擎）：设计文档见 [DF-DESIGN.md](DF-DESIGN.md)。
- **coroio**（C++20 协程异步 IO，以本线程池为执行后端）：设计文档见 [CI-DESIGN.md](CI-DESIGN.md)。
