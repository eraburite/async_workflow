# 变更说明（Change Summary）

> 提交：`ba5b1b6dda2f17a79a82a48a53decb0ad5edcc84`
>
> 标题：Fix concurrency defects, add diagnostics and stress regression
>
> 日期：2026-12-08 · 范围：25 个文件 · 规模：+1126 / -134
>
> 本文是本次提交的速览版变更说明，面向快速了解“改了什么、有什么影响、如何验证”。逐问题的定位与根因分析见 `doc/CHANGELOG.md`。

---

## 1. 变更概览

| 类别 | 涉及模块 | 摘要 |
| --- | --- | --- |
| 并发缺陷修复 | coroio / base | 协程帧跨线程释放的 use-after-free、事件泵启动竞态与 data race |
| 线程池修复 | threadpool | 关停挂起、动态线程僵尸、队列消费顺序 |
| 维测设施 | threadpool | worker 状态快照、活动探针、停滞巡检、公开诊断 API |
| 测试补强 | tests | 新增 8 例回归、修正 5 处统计时序断言 |
| 示例 | examples | 新增 shard 分片调度示例 |
| 文档 | doc / README | 同步设计书、测试清单与变更记录 |

---

## 2. 详细变更

### 2.1 协程帧生命周期（coroio）

- `CoroTask` 的 `final_suspend` 改为 `suspend_never`，完成序列统一为「发布完成标记 → 落结果 → 恢复续延」，帧由**恢复线程**在 `resume()` 尾部释放，消除跨线程恢复时的 heap-use-after-free。
- 新增 `started` 原子标记；`destroyIfSafe()` 只销毁从未启动的帧，`await_resume()` 不再销毁帧。
- 权衡：启动后被永久挂起且无人恢复的帧会泄漏，调用方必须收割，与既有契约一致。

### 2.2 事件泵并发安全（base / coroio）

- `EventPump_epoll.cpp` 与 `EventPump_win32.cpp`：`open/close/wake` 加互斥；`m_open` 改为普通布尔且**资源就绪后**才置位；`wait()` 在锁内取 fd / 句柄快照后释放锁再阻塞。
- `EventLoop::run()` 把 `running_` 的发布移到事件泵 `open()` 成功之后，使 `running()` 严格表示“泵已就绪、可安全提交”。

### 2.3 线程池关停与回收（threadpool）

- `StableThread` 新增 `StopQueue()`；`ThreadPool::Shutdown()` 调用它，关停时确定性唤醒私有队列，修复 MSVC 下偶发的永久挂起。
- `VariableThread::CanBeShutdown()` 纳入 `IsDead()`，修复缩容后的动态线程变僵尸。
- `VariableThread::Loop()` 改为公共队列优先、辅助队列空闲退避；辅助队列标注为预留接缝。

### 2.4 维测设施（threadpool）

- 新增公共头 `WorkerSnapshot.h`，定义 `WorkerActivity` 与 `WorkerSnapshot`。
- `LivedThreadBase` 内嵌 `WorkerProbe`，提供活动、迭代、任务与进展快照，热路径仅 relaxed 原子写。
- `ThreadPool` 新增公开 API：`ThreadStates()`、`DumpThreadStates()`、`LogThreadStates()`。
- 监控线程每轮执行停滞巡检，阈值默认 3000ms，可由环境变量 `TP_STALL_WARN_MS` 覆盖。

### 2.5 测试与示例

- 新增 8 例回归测试：事件泵并发 open/wake、跨线程帧生命周期、submitWrite 直测、动态伸缩回收、WaitTimeout、维测三例。
- 修正 5 处统计时序断言：完成通知早于统计落账，改为轮询到落账再断言。
- 新增 `examples/coroio_shard.cpp`：4 shard、8 key、32 任务，验证稳定路由，输出 `routing_ok=32/32 shards_used=4->PASS`。
- 用例基线：base 27 · threadpool 35 · dagflow 34 · coroio 18 · coroio_shard 3 · io_uring 5；示例 19 增至 20。

### 2.6 文档

- `README.md`、`TP-DESIGN.md`、`CI-DESIGN.md`、`TESTS.md`、`BASE-DESIGN.md` 同步计数、帧生命周期协议、维测 API、关停与回收语义、消毒器用法。
- 新增 `doc/CHANGELOG.md` 记录逐问题调试过程；本文为其速览版。

---

## 3. 行为与契约变化（升级须知）

1. `CoroTask` 帧由恢复线程释放，不再支持 owner 线程销毁已完成帧；已启动但永久挂起的帧会泄漏。
2. `EventLoop::running()` 现在只表示事件泵已成功打开，可作为提交就绪信号。
3. `IEventPump` 实现内部对 `open/close/wake` 加锁，wake 多一次无竞争加锁；接口签名未变。
4. 新增公开 API：`ThreadPool::ThreadStates/DumpThreadStates/LogThreadStates` 与 `WorkerSnapshot.h`。
5. `ThreadPool` 关停期间会停止私有队列，属确定性退出所需，不影响正常提交与执行语义。

---

## 4. 验证结果

| 验证项 | 结果 |
| --- | --- |
| CTest 全套 | 7/7 通过 |
| 6 套 gtest 随机种子 shuffle ×15 | 90 轮，0 失败 |
| 重点竞态用例 ×40（帧生命周期、事件泵并发、动态伸缩、WaitTimeout、统计、shard 归属） | 200 轮，0 失败 |
| 4 实例并发 ×12 | 12 轮，0 失败 |
| 4 套 benchmark + 20 示例 ×10 | 240 轮，0 失败 |
| MSVC ASan（tests-only）6 套 + 重点用例 ×20 | 46 轮，0 报告 |
| 合计 | 589/589 通过，未发现新的偶发竞态 |

> ASan 运行提示：需先将 MSVC 工具目录加入 PATH，否则运行时 DLL 缺失导致启动失败（非测试失败）。

---

## 5. 文件清单

| 文件 | 变更 |
| --- | --- |
| `coroio/CoroTask.h` | 帧生命周期协议重写 |
| `coroio/EventLoop.cpp` | running_ 发布点后移 |
| `base/platform/EventPump_epoll.cpp` | 加锁、m_open 后移、wait 快照 |
| `base/platform/EventPump_win32.cpp` | 同上（HANDLE 版本） |
| `threadpool/ThreadPool.h` / `.cpp` | StopQueue 关停、维测 API 与巡检 |
| `threadpool/WorkerSnapshot.h` | 新增，维测快照类型 |
| `threadpool/detail/LivedThreadBase.h` / `.cpp` | 内嵌 WorkerProbe |
| `threadpool/detail/StableThread.h` / `.cpp` | StopQueue 与活动探针 |
| `threadpool/detail/VariableThread.cpp` | 回收判定与队列顺序 |
| `tests/base_test.cpp` | 事件泵并发回归 |
| `tests/threadpool_test.cpp` | 动态伸缩、WaitTimeout、维测三例 |
| `tests/coroio_test.cpp` | 帧生命周期、submitWrite 直测 |
| `tests/dagflow_test.cpp` | 统计时序断言修正 |
| `examples/coroio_shard.cpp` | 新增 shard 示例 |
| `examples/CMakeLists.txt` | 登记 shard 示例目标 |
| `threadpool/CMakeLists.txt` | 登记 WorkerSnapshot.h |
| `README.md` | 结构与计数同步 |
| `doc/TP-DESIGN.md` / `CI-DESIGN.md` / `TESTS.md` / `BASE-DESIGN.md` | 设计书同步 |
| `doc/CHANGELOG.md` | 新增，逐问题调试记录 |
