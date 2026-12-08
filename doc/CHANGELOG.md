# 变更记录（Change Log）

> 项目：async_workflow · 日期：2026-12-07 · 范围：除 `external/` 外的全部变更
>
> 对应提交：`ba5b1b6`（并发缺陷修复与维测）、`d16a8c4`（速览版变更说明，已合并入本文）。
>
> 本文是本项目唯一的变更记录文档，按“改了什么、为什么改、怎么验证”组织：§0 为速览与文件清单，§1–§6 逐项分析，§7–§10 为验证与落地记录。原速览版 `doc/CHANGE-SUMMARY.md` 的分类概览与压测矩阵已并入 §0 与 §10.2，该文件已删除。原有设计文档（`TP/DF/CI/BASE-DESIGN.md`、`PACKAGING.md`、`TESTS.md`）的修补内容保持原样，不在此重复展开；每项末尾列出对应的文档改动位置。

---

## 0. 变更总览

### 0.1 分类速览

| 类别 | 涉及模块 | 摘要 |
| --- | --- | --- |
| 并发缺陷修复 | coroio / base | 协程帧跨线程释放的 use-after-free、事件泵启动竞态与 data race |
| 线程池修复 | threadpool | 关停挂起、动态线程僵尸、队列消费顺序 |
| 维测设施 | threadpool | worker 状态快照、活动探针、停滞巡检、公开诊断 API |
| 测试补强 | tests | 新增 8 例回归、修正 5 处统计时序断言 |
| 示例 | examples | 新增 shard 分片调度示例 |
| 文档 | doc / README | 同步设计书、测试清单与变更记录 |

### 0.2 文件清单

| 文件 | 类型 | 摘要 |
| --- | --- | --- |
| `coroio/CoroTask.h` | **Bug修复** | 帧生命周期协议改为 `final_suspend=suspend_never`，修复跨线程恢复的 heap-use-after-free |
| `coroio/EventLoop.cpp` | **Bug修复** | `running_` 改为在事件泵 `open()` 成功后发布，消除启动竞态 |
| `base/platform/EventPump_epoll.cpp` | **Bug修复** | `open/close/wake` 加互斥、资源就绪后才发布 `m_open`；`wait` 取 fd 快照 |
| `base/platform/EventPump_win32.cpp` | **Bug修复** | 同上（HANDLE 版本） |
| `threadpool/detail/StableThread.{h,cpp}` | **Bug修复+维测** | 新增 `StopQueue()`（关停唤醒私有队列）；循环接入活动探针 |
| `threadpool/detail/VariableThread.cpp` | **Bug修复+维测** | `CanBeShutdown` 纳入 `eStopped`；循环接入活动探针 |
| `threadpool/ThreadPool.{h,cpp}` | **Bug修复+新API+维测** | `Shutdown` 调用 `StopQueue`；新增 `ThreadStates/DumpThreadStates/LogThreadStates`；监控线程探针与停滞巡检 |
| `threadpool/WorkerSnapshot.h` | 新文件 | 维测快照类型与活动枚举 |
| `threadpool/detail/LivedThreadBase.{h,cpp}` | 新能力 | 公共维测探针（活动/迭代/任务/进展）与停滞告警 |
| `threadpool/CMakeLists.txt` | 构建 | 登记 `WorkerSnapshot.h` |
| `examples/coroio_shard.cpp` | 新文件 | `EventLoopGroup` 分片示例（按 key 稳定路由） |
| `examples/CMakeLists.txt` | 构建 | 新增 `coroio_shard` 目标；示例计数 19→20 |
| `tests/base_test.cpp` | 测试 | 新增事件泵并发 open/wake 回归；用例 26→27 |
| `tests/threadpool_test.cpp` | 测试 | 新增 5 例（动态伸缩、WaitTimeout、维测×3）；修正 4 处统计时序断言；35 例 |
| `tests/coroio_test.cpp` | 测试 | 新增 2 例（跨线程帧生命周期、submitWrite 直测）；18 例 |
| `tests/dagflow_test.cpp` | 测试 | 修正池统计时序断言（轮询到落账） |
| `doc/TP-DESIGN.md` | 文档 | §3.6 关闭流程与回收判定、§3.10 维测、目录树、§4.3/§4.4 |
| `doc/CI-DESIGN.md` | 文档 | §4.3 帧生命周期、§4.5 Provider/长队列现状、§7 缺陷记录、§7.1 消毒器用法、示例清单 |
| `doc/TESTS.md` | 文档 | 各套件计数与新增用例说明 |

**测试/示例基线**：base27 · threadpool35 · dagflow34 · coroio18 · coroio_shard3 · io_uring5 · examples20（含新增 `coroio_shard`）。

> 说明：`CMakeLists.txt` 等构建脚本的编译相关改动不纳入 `doc/CHANGES.diff`；表中保留的 `threadpool/CMakeLists.txt`、`examples/CMakeLists.txt` 两行仅记录与功能配对的变更（登记 `WorkerSnapshot.h`、新增 `coroio_shard` 目标），编译选项类改动不再记录。

---

## 1. 运行时崩溃与协程帧生命周期

### 1.1 `coroio_benchmark` 0xC0000005（`BM_AsyncSemaphore_Contended`）

- **现象**：访问冲突（读 `0xFFFFFFFFFFFFFFFF`），栈为 `semaphoreBody→AsyncSemaphore::release→resume→semaphoreBody` 协程尾声；约 75% 概率复现。
- **定位**：ASan 最小复现（两线程共享信号量）给出 heap-use-after-free：
  - free 侧：持有 `CoroTask` 的线程 `~CoroTaskBase→destroyIfSafe→handle_.destroy()`；
  - use 侧：恢复线程仍在 `FinalAwaiter::await_suspend` 内写协程帧（返回槽）。
- **根因**：`final_suspend` 采用对称转移方案，`finished` 在 `FinalAwaiter::await_suspend` 内发布；`get()` 的等待线程一看到 `finished` 就销毁帧，而此时恢复线程尚未退出收尾代码。
- **修复**（`coroio/CoroTask.h`）：
  1. `final_suspend` 改回 `std::suspend_never`：完成即由**恢复线程**在 `resume()` 尾部释放帧；
  2. `return_value/return_void/unhandled_exception`：`publishFinished()` → 设置 result → `resumeContinuation()`；
  3. `destroyIfSafe()` 只销毁**从未启动**的帧，已启动帧一律不 destroy；`await_resume()` 不再销毁帧。
- **权衡（已写入头注释）**：启动后被永久挂起、无人恢复的帧会泄漏；调用方必须收割（`get()`/`await`），与既有契约一致。
- **回归**：`AsyncSemaphoreTest.CrossThreadResumeFrameLifetime`（两线程共享信号量，各 2 万次），ASan 下 0 报告；修复前该 benchmark 20 次跑崩 15 次，修复后 20/20。
- **文档**：`doc/CI-DESIGN.md §4.3`（promise 生命周期与“不得由 owner 线程 destroy”的原因）、`doc/TESTS.md`（新用例说明）。

---

## 2. 线程池：关停挂起与动态线程回收

### 2.1 `threadpool_benchmark` 整套连跑偶发永久挂起（约 8/10）

- **现象**：`BM_ThreadPool_PresetCompare` 区间进程挂死，逐用例单跑全过；挂起发生在池析构的 `Join` 阶段。
- **定位**（临时阶段探针，后整理为正式维测，见 §6）：某 worker `activity=wait`、`inPop=1`、`timeout=5ms`、锁空闲，却在限时等待中永不返回。
- **根因**：`Shutdown` 只对私有队列 `Wake()`（notify），**从未调用 `stop()`**。worker 的等待条件依赖 `m_stopped` 置位或私有队列非空；`m_stopped` 恒为 false，只能依赖 5ms 超时兜底；在 MSVC 的 `condition_variable_any` 通用实现下该超时偶发不再返回，导致 `Join` 永久阻塞。
- **修复**：
  - `threadpool/detail/StableThread.h/.cpp`：新增 `StopQueue()` → 对私有队列 `stop()`（置 `m_stopped` 并唤醒）；
  - `threadpool/ThreadPool.cpp` 的 `Shutdown`：`RequestStop()→StopQueue()→Wake()→Join()`，并注释说明“只 notify 不置 stopped 不可靠”。
- **验证**：修复前 12 次跑挂 3 次；修复后 12/12，全量 benchmark ×20 通过（双平台）。
- **文档**：`doc/TP-DESIGN.md §3.6`（退出流程）。

### 2.2 缩容后的动态线程变“僵尸”

- **现象**：新增的动态伸缩端到端用例偶发失败（60 次中 1 次）：任务结束后 `VariableThread` 未被回收，`threadCount` 虚高、阻止后续缩容。
- **根因**：`VariableThread::CanBeShutdown()` 只判“生命周期耗尽”与“正在停止”两种情况。`ExecuteShrinkage` 调 `RequestStop` 后线程退出并把状态置为 **eStopped**，判定恒为假，线程永远留在 `m_variableThreads`。
- **修复**：`CanBeShutdown` 的判定改为“生命周期耗尽”、调用 `IsStopping()` 或调用 `IsDead()` 三者任一成立（`threadpool/detail/VariableThread.cpp`）。
- **验证**：新用例连跑 60 次通过；后续全量压测 0 失败。
- **文档**：`doc/TP-DESIGN.md §3.6`（回收判定含 eStopped 的理由）。

---

### 2.3 动态线程队列消费顺序修正

- **问题**：`VariableThread::Loop` 原为先查长耗时辅助队列（0ms 非阻塞）、再查公共队列（1ms 限时等待），与“公共任务优先”的语义相反——辅助队列一旦有任务，会先于公共队列被动态线程消费。
- **修复**：改为**先公共队列（`GetPrimaryQueueTask(task,0)`，非阻塞）→空闲时再取辅助队列（`GetSecondaryQueueTask(task,1)`，1ms 限时等待，保留空闲退避）**。
- **说明**：辅助队列当前仍无写入方（预留）；启用后若公共队列持续有任务，辅助任务可能被延迟，这是“公共优先”的预期取舍，已写入代码注释与设计文档。
- **测试**：辅助队列尚无公开写入路径，无法构造可断言的顺序用例；待引入长耗时路由时补充。
- **文档**：`doc/TP-DESIGN.md §4.4`、`doc/CI-DESIGN.md §7` 的顺序描述已同步。

## 3. 数据竞争：事件泵“先发布、后初始化”

### 3.1 现象

ThinkSanitizer（Linux，全部套件）在 `coroio_tests`（11 处）与 `coroio_shard_tests`（6 处）报 data race，栈均指向 `EventPump_epoll.cpp` 的 `open()` 与 `wake()`；threadpool/dagflow/base 套件 0 报告。

### 3.2 根因（两处叠加）

1. **泵侧**：`open()` 入口即 `m_open.exchange(true)`，之后才创建 `eventfd`/`epoll`（Win32 为 `CreateEventW`）。并发 `wake()` 看到“已打开”就会读/写尚未初始化的 fd/句柄；`close()` 与外部 `wake()` 也可能在 fd 复用后误写。
2. **EventLoop 侧**：`run()` 在 `open()` **之前**发布 `running_`。`EventLoopGroup::start()` 与测试的 `ReactorScope` 都以 `running()` 作为“可安全提交”的就绪信号，于是提交路径的 `wake()` 与泵初始化并发。

### 3.3 修复

- `base/platform/EventPump_epoll.cpp` / `EventPump_win32.cpp`：
  - 新增互斥位 `m_mtx` 保护 `open/close/wake`；
  - `m_open` 改为普通 `bool`，**资源全部就绪后**才置位（发布点）；
  - `wait()` 在锁内取 fd/句柄快照后释放锁再阻塞（`close()` 仍只由反应堆线程在等待循环结束后调用）。
- `coroio/EventLoop.cpp`：把 `running_.store(true)` 移到泵 `open()` 成功之后，使 `running()` 严格表示“泵已就绪、可安全 enqueue/wake”。
- **回归**：`EventPumpTest.ConcurrentWakeDuringOpenIsSafe`——并发 `wake()` 与 `open()` 竞争不崩溃/不死锁，open 之后的 wake 仍可靠送达。
- **验证**：修复后 TSan 全部套件 0 报告；ASan/UBSan 0 报告；双平台全量回归通过。
- **文档**：`doc/CI-DESIGN.md §7` 新增缺陷条目；`§7.1` 新增消毒器使用说明（WSL 上 TSan 需 `setarch $(uname -m) -R` 关闭 ASLR；MSVC ASan 与预编译 benchmark 库 ABI 冲突，消毒器构建用 `-DBUILD_BENCHMARKS=OFF`）。

---

## 4. 测试时序假设（统计落账晚于完成通知）

- **现象 1**：`threadpool_tests` 压测中 `StatisticsTest.TracksExecutionAndWaitTime` 偶发失败（期望 `completed=2`，实际 1）。
- **现象 2**：随机压测中 `DagFlowTest.PoolStatisticsPassThrough` 偶发失败（池统计比图级报告少 1）。
- **根因**：统计在 `task->Execute()`（置 future/完成通知）**之后**由 `OnTaskFinished` 累加；`future.get()` 返回或 `execute()` 返回时，最后一个任务的统计可能尚未落账。属**测试假设错误**，不是统计实现缺陷。
- **修复**（均改为轮询到落账再断言，附注释说明原因）：
  - `tests/threadpool_test.cpp` 4 处：大量提交后的 `completed`、`CountsSubmittedCompletedFailed`、`CountsCancelledTask`、`TracksExecutionAndWaitTime`；
  - `tests/dagflow_test.cpp` 1 处：`PoolStatisticsPassThrough`（轮询到与 `lastReport().completed` 一致）。
- **验证**：单测连跑 200 次通过；随机压测 0 失败。
- **文档**：`doc/TESTS.md` 对应用例说明保持原口径（用例目的不变，仅断言方式更稳）。

---

## 5. 维测设施：worker 状态快照与停滞巡检

将调试期“打印阶段/迭代”的临时手段整理为正式、低开销、可推广的维测能力。

### 5.1 设计

- **新公共头** `threadpool/WorkerSnapshot.h`：`enum class WorkerActivity{init,take-own,take-common,steal,wait,execute,shared-pop,scan,exit}`；`struct WorkerSnapshot{name,status,activity,iterations,tasks,idleUs;Describe()}`。
- **公共探针**（`LivedThreadBase`，StableThread/VariableThread 的共同基类）：
  - 热路径：`SetActivity/NoteLoopIteration/NoteTaskExecuted`，每次 1~3 次 relaxed 原子写，无锁、无格式化；
  - 采集：`ProbeSnapshot()`（在调用方线程拼装字符串）；
  - 停滞：`ReportStallIfNeeded(now)`——仅当活动不在 `execute`（长任务属正常负载）且超过阈值无循环进展时，输出一行 WARN 快照；同一停滞窗口只报一次。阈值默认 3000ms，环境变量 `TP_STALL_WARN_MS` 可覆盖。
- **公共 API**（`ThreadPool`）：
  - `std::vector<WorkerSnapshot> ThreadStates() const;`
  - `void DumpThreadStates(std::ostream&) const;`（每线程一行）
  - `void LogThreadStates(const char* reason=nullptr) const;`（WARN 逐行，供外部 watchdogs/故障注入点调用）
- **推广**：`StableThread::Loop`（take-own/take-common/steal/wait/execute/exit）、`VariableThread::Loop`（shared-pop/take-common/execute/exit）、监控线程（wait/scan/exit，随快照汇报）。
- **巡检**：监控线程每轮对全部 worker 调用 `ReportStallIfNeeded`（需 `EnableMonitor=true`；未开监控的池使用手动入口）。

### 5.2 测试

- `ThreadStatesExposeWorkerActivity`：阻塞任务在快照中为 `activity=execute`，`DumpThreadStates` 输出同源。
- `ThreadStatesIncludeMonitorThread`：快照包含 `tp-monitor` 且状态 running。
- `LogThreadStatesEmitsWarnings`：用 `tplog::SetSink` 捕获 WARN 行（头部+每线程一行）。
- 用例数：threadpool32→**35**。

### 5.3 文档

`doc/TP-DESIGN.md`：新增 §3.10 维测，目录树补 `WorkerSnapshot.h`，§4.4 `LivedThreadBase` 注明承载探针；`doc/TESTS.md`：三条用例说明。

---

## 6. 测试覆盖补强与示例

| 项 | 内容 | 说明 |
| --- | --- | --- |
| shard 示例 | 新增 `examples/coroio_shard.cpp` + CMake 目标 `coroio_shard` | 4 shard/32 任务/8 key：验证同一 key 稳定路由到目标反应堆线程、任务分散到多个 shard；输出 `routing_ok=32/32 shards_used=4->PASS` |
| submitWrite 直测 | `CoroIoApiTest.ThreadPoolProviderSubmitWriteDirect` | 直接走 `IAsyncProvider::submitWrite`（future 版接口）：成功返回字节数并回读一致；目录不存在经 future 抛异常 |
| WaitTimeout | `ThreadPoolConfigTest.WaitTimeoutValuesKeepPoolResponsive` | 负值夹取为 1ms；0/1ms/250ms 三种取值下池仍及时消费积压。注：内部实际等待时长不可从公开 API 观测，队列级超时由 `base_tests` 覆盖 |
| 长耗时辅助队列对齐 | `threadpool/ThreadPool.cpp`、`threadpool/detail/VariableThread.cpp` 注释；`TP-DESIGN §3.6/§4.3/§4.4`、`CI-DESIGN §4.5/§7` | 核实 `m_longQueue` **无写入路径**（`longQueueBacklog` 恒 0，`SubmitJob` 的 `int priority` 不参与路由）；保留接缝、标注“预留”，删除文档中“按 eLongTime 路由”的失真描述 |
| `IsCurrentTaskCancelled` | 增强 `CancelCurrentTaskSurfacesException` | 补断言：任务内取消标志对当前任务可见（此前公开 API 零覆盖） |
| 示例计数 | `examples/CMakeLists.txt`、`doc/CI-DESIGN.md` 示例清单 | 19→20 |

---

## 7. 验证记录

| 项 | Windows/MSVC | Linux/WSL(GCC) |
| --- | --- | --- |
| 构建（clean） | 0 error | 0 error |
| `ctest` | 7/7 | 7/7 |
| 套件重复 | threadpool/coroio/shard ×20–100、dagflow ×10–50、base ×10–50，0 失败 | 同左，0 失败 |
| benchmark | threadpool/coroio 各 ×10–20，全通过 | 同左 |
| examples（20 个） | 全部 rc=0 | 全部 rc=0（io_uring demo 走原生后端） |
| 随机压测（gtest shuffle 随机种子+随机 benchmark/示例+并发双套件+4 实例并行） | 22 轮 0 失败 | 13 轮 0 失败 |
| ASan+UBSan（Linux，tests-only） | — | 0 报告（修复前后均为 0，作为回归） |
| TSan（Linux，`setarch-R` 关 ASLR） | — | 修复前 17 处 data race→修复后 0 |

---

## 8. 行为与契约变化（升级须知）

1. **`CoroTask` 帧生命周期**：完成即由恢复线程释放；不再提供“owner 销毁已完成帧”的语义，已启动但被永久挂起的帧会泄漏（调用方必须收割）。`final_suspend` 不再是对称转移。
2. **`EventLoop::running()`**：现在严格表示“事件泵已 open 成功”，可作为提交就绪信号；`run()` 在 open 之前不接受“已运行”的观察。
3. **`IEventPump` 实现**：`open/close/wake` 内部加锁（wake 每次多一次无竞争加锁，约数十纳秒）；`m_open` 的发布点后移，`wait()` 使用 fd/句柄快照。`IEventPump` 接口签名未变。
4. **新增公开 API**：`ThreadPool::ThreadStates/DumpThreadStates/LogThreadStates`、`WorkerSnapshot.h`（`WorkerActivity`/`WorkerSnapshot`）；`LivedThreadBase` 增加探针方法（子类可用）。
5. **`ThreadPool` 关停**：Shutdown 期间会 `stop()` 私有队列（此前不会）；这是确定性退出所需，对正常提交/执行语义无影响。

---

## 9. 未做/后续建议

- **`EventLoopGroup` 的 shard 示例**已补；`EventLoopGroup` 的测试原有 3 例（启动/稳定路由、AsyncOp 回到所属 shard、信号量等待者回到原 shard），本轮未改。
- **停滞巡检依赖 `EnableMonitor=true`**：未开监控的池只提供手动 `ThreadStates/DumpThreadStates`；如需常驻守护，可在外层加独立 watchdog 线程周期调用 `LogThreadStates`。
- **TSan 需要关闭 ASLR（WSL2）**：已在 `doc/CI-DESIGN.md §7.1` 记录；CI 中若要启用 TSan，需按平台配置。
- **`m_longQueue` 仍是预留接缝**：若后续要恢复“长耗时优先级”能力，需要定义优先级路由语义（`SubmitJob` 的 `int priority` 目前只存不判），并补充 `eLongTime` 类的公开入口与测试。

---

## 10. 本轮落地与随机压测（2026-12-08）

上一节清单描述的是目标状态；本轮把它**完整落地到当前源码树**并做随机压测验证。

### 10.1 落地项

| 项 | 落地内容 |
| --- | --- |
| 协程帧生命周期 | `CoroTask.h` 改 `final_suspend=suspend_never`，完成序列 `publishFinished→落结果→resumeContinuation`；`TaskState` 增 `started` 原子；`destroyIfSafe()` 只销毁未启动帧，`await_resume()` 不再销毁。 |
| 启动竞态 | `EventLoop::run()` 的 `running_` 发布移到泵 `open()` 成功之后。 |
| 事件泵并发 | `EventPump_epoll.cpp`/`EventPump_win32.cpp` 的 `open/close/wake` 加互斥，`m_open` 改普通 bool 且资源就绪后发布，`wait()` 取句柄快照后释放锁再阻塞。 |
| 线程池关停与回收 | `StableThread::StopQueue()` + `Shutdown` 调用；`CanBeShutdown` 纳入 `IsDead()`；`VariableThread::Loop` 改公共队列优先；`m_longQueue` 标注预留。 |
| 维测设施 | 新增公共头 `threadpool/WorkerSnapshot.h`；`LivedThreadBase` 内嵌 `WorkerProbe` 与活跃/迭代/任务探针；`ThreadPool::ThreadStates/DumpThreadStates/LogThreadStates`；监控线程停滞巡检（`TP_STALL_WARN_MS`）。 |
| 测试基线 | 补 8 例：`ConcurrentWakeDuringOpenIsSafe`、`CrossThreadResumeFrameLifetime`、`ThreadPoolProviderSubmitWriteDirect`、`DynamicThreadsExpandAndReclaim`、`WaitTimeoutValuesKeepPoolResponsive`、维测×3；修正 5 处统计时序断言（threadpool×4、dagflow×1）。计数达 base27/threadpool35/dagflow34/coroio18。 |
| 示例 | 新增 `examples/coroio_shard.cpp`（4 shard/8 key/32 任务，稳定路由），示例 19→20，输出 `routing_ok=32/32 shards_used=4->PASS`。 |
| 文档 | `README.md`、`TP-DESIGN.md`、`CI-DESIGN.md`、`TESTS.md`、`BASE-DESIGN.md` 同步计数、帧生命周期协议、维测 API、关停/回收语义、消毒器用法与各缺陷条目。 |

### 10.2 随机压测与竞态排查

按记录 §7 口径执行，**未发现新的偶发竞态**。第二次全量压力回归共 6 阶段 589 步，全部通过：

| 验证项 | 结果 |
| --- | --- |
| CTest 全套（Windows/MSVC Debug） | 7/7 通过 |
| 6 套 gtest 随机种子 `--gtest_shuffle` ×15 | 90 轮，0 失败 |
| 重点竞态用例 ×40（帧生命周期、事件泵并发、动态伸缩、WaitTimeout、统计落账、shard 归属） | 200 轮，0 失败 |
| 4 实例并发（threadpool/coroio/dagflow/integration）×12 轮 | 12 轮，0 失败 |
| 4 套 benchmark + 20 示例 ×10 轮 | 240 轮，0 失败 |
| MSVC ASan（tests-only）6 套 + 帧生命周期/事件泵用例 ×20 | 46 轮，0 报告 |
| 安装 + 工程外 `find_package(async_workflow_dev)` | `consumer smoke: PASS` |
| 合计 | 589/589 通过 |

**ASan 运行踩坑**（已写入 `doc/CI-DESIGN.md §7.1`）：
- 构建期：Git Bash 下 `/fsanitize=address` 被误当路径转换，需 `MSYS2_ARG_CONV_EXCL='*'`；链接阶段需把 Windows SDK `bin/<ver>/x64`（含 `rc.exe`）加入 PATH；MSVC ASan 与预编译 benchmark 库 ABI 冲突，须 `-DBUILD_BENCHMARKS=OFF`。
- 运行期：执行 ASan 测试前须把 MSVC 工具目录（如 `VC/Tools/MSVC/<ver>/bin/Hostx64/x64`）加入 PATH，否则运行时 DLL `clang_rt.asan_dynamic-x86_64.dll` 缺失导致启动失败（`rc=127`，非测试失败）。
