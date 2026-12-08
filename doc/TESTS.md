# 测试用例说明

> 127个gtest用例，分布在7个文件；本文按"这个用例为什么存在、断言什么、失败意味着什么"逐条说明。
> 覆盖对象与设计章节的对应关系见各节开头；运行方式见§7，已知缺口见§8。

| 文件 | 用例数 | 覆盖对象 | 前置条件 |
| --- | --- | --- | --- |
| `tests/base_test.cpp` | 27 | base层基础设施（同步原语、容器、事件泵、小工具） | 无 |
| `tests/threadpool_test.cpp` | 35 | threadpool（提交、退出模式、三类策略、统计、访问者、动态伸缩、维测） | 无 |
| `tests/dagflow_test.cpp` | 34 | dagflow（DAG语义、组构件、超时、运行控制、监控可视化） | 无 |
| `tests/coroio_test.cpp` | 18 | coroio协程层（后端无关，走线程池回落） | 无 |
| `tests/coroio_shard_test.cpp` | 3 | `EventLoopGroup`分片调度与恢复归属 | 无 |
| `tests/coroio_iouring_test.cpp` | 5 | Linux io_uring原生后端 | Linux 始终构建；运行时不支持则整组 SKIP |
| `tests/coroio_ioring_test.cpp` | 5 | Windows I/O Ring原生后端 | SDK有`<ioringapi.h>`；运行时不支持则整组SKIP |

---

## 1. base（`tests/base_test.cpp`，27例）

覆盖[BASE-DESIGN.md](BASE-DESIGN.md)§3的每一类基础设施。判据是"base的东西必须自证"——此前这些通用件挂在`DagFlowToolsTest`名下，组件搬进base后测试归属也一起搬了。

### CompilerHintsTest

| 用例 | 目的 |
| --- | --- |
| `MacrosPreserveConditionValue` | `LIKELY/UNLIKELY`只能影响提示、不能改变语义。分支预测宏由CMake注入的`TP_COMPILER_MSVC`决定展开形式，若宏没加括号或宏值传错，复合条件（`a==1&&b==1`）会被运算符优先级拆开——本用例正是抓这个。 |

### LifetimeGuardTest

| 用例 | 目的 |
| --- | --- |
| `RunsOnScopeExit` | 离开作用域必然执行一次回调（线程退出清理依赖这一点）。 |
| `DismissSkipsCallback` | `dismiss()`后不再执行，避免"任务已正常收尾→析构又回滚一次"。 |
| `SwallowsCallbackException` | 回调抛异常**不得外泄**：析构函数隐式`noexcept`，外泄即`std::terminate`。用例断言异常被吞且回调确实执行过（只`SUCCEED()`，因为正常路径就是"什么都不抛出"）。 |

### TSynchronizeTest

| 用例 | 目的 |
| --- | --- |
| `SpinLockMutualExclusion` | 2线程×2万次累加必须得到40000。`TSpinLock`是`ThreadSafeDeQueue`的`Lock`实参（`StableThread`的私有队列用它），坏在这里就是数据竞争。 |
| `SemaphoreBlocksUntilSignal` | `TSemaphore`无许可时确实阻塞、`signal()`后才放行——固定线程的空闲等待建立在它之上。 |
| `SemaphoreTimedWait` | 超时路径返回false、有许可时立刻返回true。注意`timeout<0`在实现里是"无限等待"，所以本用例不用负值（否则死等）。 |

### QueueTest

| 用例 | 目的 |
| --- | --- |
| `DequeueFifoAndLifo` | `ThreadSafeDeQueue`的三种取法语义：`push_front`抢占队首、`pop_front`顺序消费、`try_pop_back`从队尾窃取——工作窃取就靠这三件套。 |
| `DequeueTimedPopTimesOut` | 空队列上`pop_front(timeout)`在约定期限返回空值（验证计时等待真的超时、也真的醒来）。 |
| `DequeueDiscardAndCount` | `discardAndCount()`返回被丢弃的元素数并与`pop`互斥——上层要靠它精确回退"排队中"计数，返回值错了统计就假。 |
| `DequeueStopWakesWaiter` | `stop()`唤醒阻塞中的`pop_front`并返回`nullopt`：这是线程池关停不卡死的关键路径。 |
| `PriorityQueueOrdersByComparator` | `TPriorityQueue`按`Compare`出队（priority小者先出），且空队列`try_pop`返回空。 |
| `CircularQueueOverwritesOldestWhenFull` | 环形队列写满覆盖最旧、`front()`随之前移、`overrun_counter`计数递增——`RingBufferSchedulingStrategy`的"丢最旧保最新"语义来自这里。 |
| `RingBufferPushOrDiscardAndPop` | 背压三态中的`push_or_discard`：满了丢弃新元素并计入`discard_counter`；随后`pop(timeout)`在空队列超时。 |

### EventPumpTest

对应[CI-DESIGN.md](CI-DESIGN.md)§4.1。事件泵是`EventLoop`唯一的底层依赖，两平台两份实现跑同一组用例。

| 用例 | 目的 |
| --- | --- |
| `OpenWakeWaitRoundtrip` | 完整生命周期：`open()`成功→无人唤醒时`wait()`超时返回false→`wake()`后`wait()`返回true→`close()`安全。 |
| `CrossThreadWake` | 另一个线程`wake()`能叫醒本线程的`wait()`（跨线程可见性；epoll+eventfd与Win32 auto-reset Event都要满足）。 |
| `MultipleWakesMayCoalesce` | 连续3次`wake()`允许被一次`wait()`合并消费——这是**契约**而非bug：EventLoop因此必须在醒来后drain整个就绪队列，而不是假设"一次wake对应一次恢复"。 |
| `ConcurrentWakeDuringOpenIsSafe` | 回归事件泵"先发布、后初始化"竞态：并发`wake()`与`open()`/`close()`竞争200轮不崩溃、不死锁；`open()`之后的`wake()`仍可靠送达。对应[CI-DESIGN.md](CI-DESIGN.md)§7缺陷条目。 |

### ContainerTest/AlgorithmTest/RandomTest/TimeTest

| 用例 | 目的 |
| --- | --- |
| `LruCacheEvictsLeastRecent` | `get()`会刷新热度，容量满时淘汰**最久未使用**而非最早插入。 |
| `TrieSearchPrefix` | `search`（精确）与`startsWith`（前缀）语义区分，含"存在前缀但不是完整词"的边界。 |
| `UniqueVectorKeepsOrder` | 去重同时保留首次出现顺序。 |
| `Distances` | 三种距离的数值正确性（3-4-5直角三角形、同向向量余弦距离0）。 |
| `DistanceCalculatorBatchAndTypes` | 类型在构造期确定的计算器：批量结果逐条正确+`type()`回读，覆盖批量接口与维度不一致的处理。 |
| `RangeIntWithinBounds` | 闭区间边界正确，含`rangeInt(7,7)`恒等于7。 |
| `UniformInUnitInterval` | `uniform()`落在`[0,1)`。 |
| `ThreadSafeUnderConcurrency` | 3线程并发取随机数不越界：全局引擎+互斥的设计目的就是不出现数据竞争。 |
| `StopwatchMeasures` | 睡10ms后`elapsedMs()≥5`、`elapsedUs()≥5000`，即计时方向与量纲正确（留余量避免抖动误报）。 |

---

## 2. threadpool（`tests/threadpool_test.cpp`，35例）

覆盖[TP-DESIGN.md](TP-DESIGN.md)的提交、退出模式、三类策略、统计、访问者、动态伸缩与维测。

### ThreadPoolConfigTest

| 用例 | 目的 |
| --- | --- |
| `SetThreadBoundsValidates` | 非法线程上下界被拒绝/收敛（`Min>Max`之类不能让池起在病态配置上）。 |
| `BuiltinPresets` | 内置预设（Default/SingleThreaded等）的边界值符合契约，防止有人改了预设而下游静默劣化。 |
| `CpuBoundPresetMonitorsOff` | CPU密集型预设**关闭**监控与动态扩容：计算池不该被伸缩线程打扰。 |
| `IoBoundPresetMonitorsOnAndScales` | IO密集型预设`Max>Min`且开启监控：阻塞IO需要动态线程顶上去。 |
| `SingleThreadedPreset` | 单线程预设min=max=1、监控关——用于确定性重放与串行化调试。 |
| `WaitTimeoutValuesKeepPoolResponsive` | 队列等待超时取负值夹取为1ms；0/1/250ms三种取值下池仍及时消费积压。对应[TP-DESIGN.md](TP-DESIGN.md)§3.6。 |

### ThreadPoolTest（提交与生命周期）

| 用例 | 目的 |
| --- | --- |
| `SubmitReturnsValue` | 有返回值任务经`future`取回正确结果（门面主路径）。 |
| `SubmitVoidTask` | void任务能提交并确实执行（计数器+1）。 |
| `SubmitWithArgs` | 变参转发正确（`SubmitJob(key,prio,timeout,fn,args...)`）。 |
| `PropagatesException` | 任务内异常经`future.get()`在原调用方重抛，而不是让worker线程崩掉。 |
| `StressManyTasks` | 大量任务无丢失、无重复执行（每个任务恰好一次）。 |
| `CancelCurrentTaskSurfacesException` | 任务自身取消当前作业后，`future`侧以异常收场（取消语义对调用方可见）。 |
| `GracefulShutdownDrainsQueuedTasks` | `eGraceful`：队列里的任务全部跑完才退出。 |
| `ImmediateShutdownDiscardsQueuedTasks` | `eImmediate`：正在执行的之外，排队任务被丢弃（示例中计数为0）。 |
| `RejectSubmitAfterShutdown` | 关停后再提交必须抛，不能静默丢弃。 |
| `FlushDiscardsQueuedTasks` | `Flush()`丢弃尚未开始的排队任务（先占住唯一worker制造积压，再断言大部分未执行）。 |
| `FlushStatsRecorded` | `Flush()`不影响已提交计数的可读性——统计口径在异常路径也要自洽。 |
| `StopAcceptingWaitsRunningDiscardsQueue` | `eStopAccepting`：等运行中的做完、丢弃队列里的（两种退出模式的中间档）。 |
| `ForeachThreadVisitsAllStable` | 访问者恰好访问每个固定线程一次，且`NativeHandle`互不相同（证明拿到的是不同worker，而非同一线程重复回调）——亲和性定制的正确性前提。 |
| `CpuBoundPresetRuns` | 用CPU预设真正跑起来并取回结果（防止预设只在配置层自洽、起不来线程）。 |
| `DynamicThreadsExpandAndReclaim` | 回归动态线程僵尸：制造积压触发扩容，空闲后动态线程应被回收（`CanBeShutdown`纳入`eStopped`）。对应[TP-DESIGN.md](TP-DESIGN.md)§3.6。 |
| `ThreadStatesExposeWorkerActivity` | 阻塞中任务在快照里`activity=execute`，`DumpThreadStates()`输出与快照同源。 |
| `ThreadStatesIncludeMonitorThread` | 开启监控时快照包含`tp-monitor`且状态为running。 |
| `LogThreadStatesEmitsWarnings` | `LogThreadStates("reason")`经日志sink捕获到WARN行：1条头部+每worker一条。 |

### DispatchStrategyTest

| 用例 | 目的 |
| --- | --- |
| `RoundRobinCycles` | 轮询分派按0→1→2循环，同一路由键不粘线程。 |
| `HashStripingIsDeterministic` | 哈希条带化：同一`routingKey`两次结果相同、且落在`[0,n)`内——条带化缓存友好性的前提是稳定性。 |
| `LeastLoadPicksMinPending` | 最少任务优先：给定各线程待处理数，选中最小者。 |

### SchedulingStrategyTest

| 用例 | 目的 |
| --- | --- |
| `FifoOrder` | 默认调度按提交顺序出队。 |
| `LifoOrder` | LIFO调度反向出队（尾部优先，适合短任务降低尾延迟）。 |
| `PriorityOrder` | 优先队列调度按优先级出队（high→mid→…）。 |
| `RingBufferOverwritesOldest` | 环形缓冲调度在容量满时丢最旧、保最新（与`CircularQueue`用例呼应，但这里验证的是**调度器接线**正确）。 |

### StatisticsTest

| 用例 | 目的 |
| --- | --- |
| `CountsSubmittedCompletedFailed` | 100提交/75成功/25抛异常，三个计数精确——监控系统的数据源头。 |
| `CountsCancelledTask` | 被取消的任务计入`totalCancelled`且**不**计入`totalCompleted`。 |
| `TracksExecutionAndWaitTime` | 执行耗时与排队耗时都被记录且>0（`avg_exec_us`/`max_wait_us`等指标可用）。 |
| `StatisticsCallbackInvoked` | 开启监控（10ms间隔）后回调确实被触发至少一次。 |

---

## 3. dagflow（`tests/dagflow_test.cpp`，34例）

覆盖[DF-DESIGN.md](DF-DESIGN.md)的主要机制；**未覆盖项见§8**（Dynamic非快乐路径、setup/teardown级联、DOT净化等）。

### DagFlowTest（核心语义）

| 用例 | 目的 |
| --- | --- |
| `DiamondExecutesInDependencyOrder` | 菱形`a→{b,c}→d`的完成顺序满足偏序（d必然最后、a必然最先）。 |
| `BothEngineModesProduceSameCompletion` | **Wave与Dynamic两种调度模式产出完全一致**——调度实现可以换，语义不能变（本项目最核心的等价性断言）。 |
| `SharedParamTypedLookup` | 黑板的类型安全：同名不同类型取到`nullptr`，不做`dynamic_cast`也不会误取。 |
| `FailurePropagatesAndSkipsDownstream` | 上游失败→`execute`返回失败且下游被跳过（`tasksSkipped`生效）。 |
| `ExceptionInTaskIsIsolated` | 任务抛异常被框架捕获为失败状态，**池和流水线不被打坏**，同一批任务可再次成功执行。 |
| `GroupRunsChildrenAsSubDag` | `TaskGroup`作为黑盒节点执行其内部子图。 |
| `GroupInnerDependencyRespected` | 组内部的前驱关系同样被尊重（递归调度不是平铺乱序）。 |
| `ChoiceSelectsExactlyOne` | `ChoiceTask`恰好选中一个子任务执行。 |
| `PredicateRunsMatchedOnly` | `PredicateTask`只执行命中谓词的分支。 |
| `SomeReturnsAfterThreshold` | `SomeTask`达到阈值即返回，且明显早于全部完成（远小于2000ms的等待上限）。 |
| `InterceptorsWrapEveryTask` | 拦截器`beforeRun/afterRun`对每个任务各触发一次（横切能力的计数正确性）。 |
| `ReportCallbackReceivesStats` | `setReportCallback`在`execute`结束时同步收到与本次执行一致的报告快照。 |
| `PoolStatisticsPassThrough` | 图级统计之下，线程池级统计可直通读取（三层监控同源）。 |
| `MaxParallelismAnalysis` | 菱形图的最大并发度算得2（b、c同层）——报告里的`maxParallelism`可信。 |
| `CycleDetected` | 人为构环时`execute`失败且消息含`cycle`（环防护，含防止DFS无限递归）。 |
| `UnregisteredDependencyDetected` | 依赖了未加入流水线的任务时报错，含`unregistered`——静默丢边比报错危险得多。 |
| `BarrierWaitsAsyncWorks` | `BarrierTask`+`submitAsync`：栅栏等齐3个参与者后才放行。 |
| `MessageQueueAndTopic` | 消息队列的基本出入队与topic注册表可用。 |
| `PeriodicJobTicksDuringExecute` | 周期任务在执行期间持续tick（按负载估算约40次，断言下限10次以免抖动）。 |

### DagFlowTimeoutTest（元素级超时三策略）

| 用例 | 目的 |
| --- | --- |
| `AsErrorStopsGraph` | `AsError`：超时视为失败并中止后续调度，消息含`timed out`。 |
| `HoldByPipelineWaitsForCompletion` | `HoldByPipeline`（注意：**本工程代码默认是`AsError`**，三个超时用例都显式传策略）：超时不算失败，但`execute`返回前等待该任务收尾（断言确实等了≥280ms）。 |
| `NoHoldReturnsFast` | `NoHold`：超时视为成功并立即放行，收尾不阻塞`execute`。 |

三个用例合起来锁住"同一份超时判定×三种收尾策略"的行为差异；任一策略互相污染都会被这三个断言抓住。

### DagFlowControlTest（运行控制）

| 用例 | 目的 |
| --- | --- |
| `CancelStopsScheduling` | `cancel()`后不再派发新任务，`execute`返回code`-2`；取消标志在下一次执行前被重置（可重跑）。 |
| `YieldResumePausesDispatch` | `yield()`期间新任务确实未派发，`resume()`后才执行——暂停/恢复不丢任务、不重复执行。 |
| `CooperativeHoldUntilCancel` | 协作式hold：任务自己循环直到被取消才结束。 |

### DagFlowDumpTest/DagFlowApiTest

| 用例 | 目的 |
| --- | --- |
| `ProducesGraphvizDot` | DOT输出含`digraph DagFlow`与节点名（可视化不被静默改坏，含标识符净化）。 |
| `TimingRecorderFeedsPerfLabels` | 计时记录器采集到的耗时能进入`PerfMap`并喂给DOT导出（性能标注链路闭合）。 |
| `StreamOperatorAddsDependency` | `depend(a,b)`与`operator>>`语义等价。 |
| `OperatorArrowSyntax` | `(*a)>>(*b)`语法糖确实建立依赖。 |
| `TaskGroupChildTasksAndCount` | 组的`childCount()`/`childTasks()`快照与实际一致。 |
| `SomeThresholdRuntimeSetter` | 阈值可运行期设置，达到阈值即返回、其余后台收尾。 |
| `PredicateSequentialMode` | 谓词分支串行模式下按注册顺序执行，未命中的分支不跑。 |
| `AnalyzerComputesDepthAndWidth` | `DagAnalyzer`独立算出深度3、最大宽度2（结构分析与执行统计解耦，两者结论应一致）。 |
| `PoolAccessorAndClearLifecycle` | `pipeline.pool()`可直接兜底提交作业；`clear()`清空任务与图但不销毁池（复用流水线对象）。 |

---

## 4. coroio（`tests/coroio_test.cpp`，18例）

全部**后端无关**：走`ThreadPoolProvider`回落路径，因此任何平台都应绿。

### CoroTaskTest

| 用例 | 目的 |
| --- | --- |
| `ReturnsValue` | `co_return`的值经`get()`取回。 |
| `VoidTask` | void特化正常工作（`return_void`路径）。 |
| `PropagatesException` | 协程体内异常经`get()`重抛，而不是`std::terminate`。 |
| `LazyUntilStart` | **惰性语义**：`CoroTask`构造后不执行，`start()`才推进第一帧（防止"创建即启动"造成隐式竞态）。 |
| `CoAwaitChaining` | 协程嵌套调用（内层任务的值参与外层计算）结果正确。 |

### EventLoopTest

| 用例 | 目的 |
| --- | --- |
| `ResumeOnReactorThread` | **单一恢复点**：协程恢复线程id等于`loop.threadId()`。这是整个框架的核心不变式——多线程恢复续延链会引发悬垂与竞态。 |
| `DoubleStartAndStopIdempotent` | `run()` 的 `started_` 守卫确保重入直接返回、`stop()` 幂等，不产生第二个反应堆线程、不重复join。 |

### AsyncSemaphoreTest

| 用例 | 目的 |
| --- | --- |
| `ImmediateAcquireWhenAvailable` | 有配额时`await_ready`快路径直接通过，不挂起。 |
| `BlocksUntilRelease` | 无配额时挂起、`release()`后按FIFO唤醒，且**配额是转移的**（第二个等待者拿到释放的许可，计数不回滚）。 |
| `CrossThreadResumeFrameLifetime` | 回归协程帧UAF：两线程共享信号量各2万次 acquire/release，恢复线程写返回槽期间 owner 不得销毁帧。对应[CI-DESIGN.md](CI-DESIGN.md)§4.3。 |

### AsyncOpTest

| 用例 | 目的 |
| --- | --- |
| `OffloadsWorkAndResumes` | 作业确实跑在池线程（`ranOnWorker`计数）、结果经反应堆回到协程、值正确。 |
| `PropagatesWorkException` | 池线程里抛出的异常被搬回协程并在`get()`处重抛（跨线程异常传递）。 |

`AsyncOp`的`co_await`顺序（先写句柄再submit）专门用于消除"完成先于挂起"的竞态，`OffloadsWorkAndResumes`在同步完成（作业极快）时同样成立。

### CoroIoIntegrationTest/CoroIoApiTest

| 用例 | 目的 |
| --- | --- |
| `ConcurrentFileWritesWithFlowControl` | 12个并发写+限流3：全部成功，且**实测在途峰值≤3**——限流是这套组合的核心承诺。 |
| `WriteFileAsyncRoundtrip` | `tests/async_file_write.hpp`组合件写后可回读且字节一致。 |
| `ThreadPoolProviderNativeAsync` | 线程池后端`nativeAsync()`必须为false（上层据此判断是否内核级异步）。 |
| `EventLoopResumedCount` | 监控计数器`resumedCount()`可查询（与日志同源的可观测口径）。 |
| `SemaphoreAttachLoop` | 去全局化设计：信号量可先构造后`attachLoop()`，唤醒统一走反应堆线程。 |
| `ThreadPoolProviderSubmitWriteDirect` | 直接走`IAsyncProvider::submitWrite`（future接口）不经`AsyncWrite`：成功返回字节数且回读一致，目录不存在经future抛异常。 |

---

## 4.5 shard 分片调度（`tests/coroio_shard_test.cpp`，3例）

覆盖[CI-DESIGN.md](CI-DESIGN.md)§4.2.1：分片后"任务从哪个 shard 挂起，就回哪个 shard 恢复"。

| 用例 | 目的 |
| --- | --- |
| `StartsDistinctReactorsWithStableRouting` | 3个`EventLoop`跑在3条不同线程；同一 key 稳定落到同一 shard，`loopFor`与`loop(shardOf)`一致。 |
| `AsyncOpResumesOnOwningShard` | 未在协程体内显式注入 loop 的`AsyncOp`绑定当前 shard；完成（跨线程 done）后续延回到原反应堆线程，`current()`与`threadId()`均匹配。 |
| `SemaphoreWaitersReturnToTheirOwnShard` | 一个共享信号量跨 3 shard 限流，等待者各自记录所属 shard；`release(3)`后三个协程分别在原 shard 恢复，`available()`归零。 |

---

## 5. io_uring后端（`tests/coroio_iouring_test.cpp`，5例）

Linux 下始终构建；`IoUringProvider::supported()` 运行时探测失败（包括 WSL2 内核禁用 io_uring）时整组 SKIP。见[CI-DESIGN.md](CI-DESIGN.md)§4.5。

| 用例 | 目的 |
| --- | --- |
| `NativeFlagAndAvailability` | 后端可用时`nativeAsync()`为true——上层据此区分"真异步"与"线程池代理"。 |
| `NativeFileWriteRoundtrip` | 协程`co_await asyncWrite`走通OPENAT→WRITE→CLOSE三段状态机，文件落盘且内容正确。 |
| `WriteFailureReportsErrno` | 往不存在的目录写→OPENAT失败，`errno`被原样回传（非0），错误不是被吞成"失败但原因未知"。 |
| `ConcurrentWritesWithFlowControl` | 原生后端下并发写+限流仍然全部成功（提交线程与反应堆的配合无死锁）。 |
| `ParityWithFallbackProvider` | **同一份协程代码**分别用`ThreadPoolProvider`与`IoUringProvider`执行，结果逐字节一致。这是`IAsyncProvider`接缝是否名副其实的唯一硬证据。 |

---

## 6. Windows I/O Ring后端（`tests/coroio_ioring_test.cpp`，5例）

与§5刻意保持镜像：5例里有4例同名（`NativeFileWriteRoundtrip`、`ConcurrentWritesWithFlowControl`、`ParityWithFallbackProvider`，以及失败回传错误码那例），只有探测相关的用例名不同——因此按用例名过滤`--gtest_filter=*ParityWithFallbackProvider`会同时命中两套后端，对比结果一目了然。符号经运行时`GetProcAddress`解析，所以**在不支持的机器（如Win10）上整组GTEST_SKIP而非失败**——程序也不会加载失败，因为全程不静态链接`api-ms-win-core-ioring`。

| 用例 | 目的 |
| --- | --- |
| `SkipsGracefullyWhenUnsupported` | 探测本身绝不能让进程崩：`IoRingProvider::supported()` 为 false（API set 符号/版本/WRITE 操作未解析成功）时安全SKIP；支持时`nativeAsync()`为true。 |
| `NativeFileWriteRoundtrip` | 200KB 文件正常写入与回读一致，`nativeWriteCount()>0`；覆盖 CreateFileW→BuildIoRingWriteFile 的分块提交与多个64KiB CQE 的 offset 推进。 |
| `WriteFailureReportsError` | 非法路径写失败，错误以非0异常错误码回传；原生路径抛携带 Win32 码的 `std::system_error`，仅运行时探测失败回落时接受 `runtime_error`。 |
| `ConcurrentWritesWithFlowControl` | 原生后端下 12 并发写+限流3 全部成功，`nativeWriteCount()>=12`，提交线程与反应堆无死锁。 |
| `ParityWithFallbackProvider` | 与回落后端的逐字节结果一致性（同§5的parity断言），原生侧确有写提交。 |

---

## 7. 运行

```bash
ctest --test-dir build -C Debug # 全部测试目标（含集成示例；Windows 原生后端按 SDK 探测增减，Linux io_uring 始终注册）
./build/artifacts/dagflow_tests --gtest_filter='DagFlowTimeoutTest.*' # 单套件
./build/artifacts/base_tests --gtest_repeat=40 --gtest_brief=1 # 压力回归
```

按平台预期：

| 套件 | Windows | Linux/WSL |
| --- | --- | --- |
| base/threadpool/dagflow/coroio/coroio_shard | 全跑 | 全跑 |
| coroio_iouring | 不构建 | 始终构建；运行时不支持则 SKIP 5 例 |
| coroio_ioring | 有SDK头则构建；Win10运行时SKIP 5例 | 不构建 |

并发类用例（自旋锁、限流峰值、超时、后端压力）历史上出现过偶发挂起，因此**结构性改动后至少跑`--gtest_repeat=40`**；基线数据：base ×40、coroio ×40、threadpool ×20、dagflow ×10、io_uring ×30均为0失败。

随机压测（CHANGELOG §7口径）：6套gtest各用随机种子`--gtest_shuffle`×15；4实例并发（threadpool/coroio/dagflow/integration）×12轮；4套benchmark与20个示例×10轮；MSVC ASan（tests-only，examples/benchmark关闭）下6套件全绿，帧生命周期与事件泵并发用例各×20轮无ASan报告。以上均无偶发竞态/内存错误。

---

## 8. 已知未覆盖的部分

诚实列出，避免"全绿"被误读成"全部验证过"：

- **`VariableThread`动态伸缩的实际发生**：已由`DynamicThreadsExpandAndReclaim`覆盖——制造积压触发扩容、空闲后验证动态线程归零（`CanBeShutdown`纳入`eStopped`的回归）。仍未验证"扩容瞬间被取消/缩容"这类交错时序。
- **工作窃取的跨线程路径**：`try_pop_back`有单元级用例（§1 QueueTest），但"空闲线程从邻居队尾偷到任务"这条端到端路径没有专项断言；`IThreadPoolMediator::GetThreadPeerCount`同样只被间接经过。
- **dagflow的`setup()/teardown()`级联**：`GroupRunsChildrenAsSubDag`断言了执行顺序，但组对子任务的setup/teardown级联调用没有直接计数断言（源码中`teardown`未被任何用例提及）。
- **shard 分片的极端争用**：`coroio_shard_test`已验证多反应堆路由、默认 loop 归属与跨 shard 信号量唤醒；尚未做每 shard 上万任务的生产级压力基线。
- **`AsyncOp`的取消/超时**：调用方轮询 `done()` 兜底（`CoroTask` 无 `waitFor`），但没有用例覆盖"协程已挂起而调用方放弃等待"的处置。
- **大文件与部分写**：后端写用例都是KB级；`written<size`的部分写分支只由`submitWrite`回落路径的`EIO`逻辑覆盖，原生后端未做部分写注入。
- **`TPriorityQueue::stop()`的唤醒路径**（`base/queue/TPriorityQueue.h`）：双端队列有`DequeueStopWakesWaiter`，优先队列没有对应用例——关停时若队列里有阻塞中的消费者，行为未被验证。
- **Dynamic模式的非快乐路径**：取消、yield/resume、三种超时、环检测、未注册依赖全部只在默认Wave下测；Dynamic的`aborted`/drain/skip收敛无用例（`BothEngineModesProduceSameCompletion`只验证正常完成）。
- **组构件边界**：`ChoiceTask`越界下标、`PredicateTask`未登记谓词的默认命中、`SomeTask`阈值夹取/空子集、`BarrierTask::attach(future)`（测试只用了`attachAsync`）。
- **监控与导出的细节**：`TimingRecorder::reset()`、DOT的标识符净化/超时标注/嵌套组、`DagReport::avgRunUs/maxRunUs`的精确口径。
- **`ParamStore`同名覆盖与`contains()`、`MessageQueue`的阻塞`pop()`**：只测了类型不符返回nullptr与有数据时的pop/tryPop。
- **`EventLoop::stop()`的drain语义**：`DoubleStartAndStopIdempotent`只测幂等，没测"退出前已入队就绪的句柄会被resume、挂起在await上等待外部完成的协程不会被resume"这两条契约。
- **`AsyncOp`的同步完成路径**：gtest里`ThreadPoolProvider`的作业至少睡20ms，真正"submit内同步完成"只在benchmark的`InlineProvider`（`benchmarks/coroio_bench.cpp`）出现，未进回归。
- **`AsyncSemaphore`的double-check竞态窗口**：只测立即获取与阻塞后release，未构造"await_ready判定后、await_suspend前配额被释放"的竞态。
- **原生后端的 `submit(f)` 内联退化路径**：io_uring/I/O Ring测试只走`AsyncWrite`，没有以原生后端构造 `AsyncOp`（注入 future→done 适配）的用例。
- **`resumedCount()`的计数语义**：只断言`>=0`，未验证每次恢复确实+1。
- **`ThreadPoolConfig::WaitTimeout`生效性**：`WaitTimeoutValuesKeepPoolResponsive` 已覆盖负值夹取为1ms与0/1/250ms三种取值下池仍及时消费积压；但内部实际等待时长不可从公开API观测，队列级超时由§1 QueueTest覆盖。

补这些用例时的建议顺序：动态伸缩端到端→窃取端到端→teardown级联（三项都是曾经真出过问题的地方）。
