# coroio设计文档

> C++20协程+跨平台事件驱动的异步IO框架｜依赖：本项目`threadpool`｜平台：Windows/Linux(WSL)
>
> 整合自早期 Test_asio2 原型（epoll+eventfd协程调度器、异步信号量、异步文件写demo），
> 按本工程分层规范（base/threadpool/dagflow/coroio）重构，并将平台差异收束到CMake。

---

## 1.定位与设计原则

`coroio`面向**IO密集型任务**：用C++20协程把"提交阻塞IO→回调/轮询→续延恢复"的异步流程写成顺序代码，底层执行落在`threadpool`。设计原则：

1. **单一恢复点/多分片**：每个`EventLoop`只有一个反应堆恢复点；`EventLoopGroup`按 shard 把不同任务分到多个恢复点，既保留"单循环内串行恢复"的安全性，又避免恢复吞吐全部压在一条线程上；
2. **后端可替换**：IO执行通过`IAsyncProvider`抽象，协程层不感知后端形态。当前有三套实现：线程池代理（默认回落）与两套内核后端（Linux liburing io_uring、Windows I/O Ring，均由CMake探测后条件编译）；新增后端只需实现同一接口，协程代码零改动；
3. **去全局化**：Test_asio2用`g_scheduler/g_semaphore`全局单例；本框架改为对象注入，可测、可多实例；
4. **跨平台宏收束CMake**：源码零`#if defined(_WIN32)`，epoll/eventfd与Win32 Event分别放`base/platform/EventPump_*.cpp`，由CMake选择编译（事件泵本身是通用唤醒原语，已属base层）；
5. **值语义协程句柄**：`CoroTask`惰性、可收割（future）、异常不terminate。

## 2.分层架构

```
┌───────────────────────────────────────────────────────────────┐
│ 门面CoroIo.h │
├───────────────────────────────────────────────────────────────┤
│ 接口IAsyncProvider（后端接缝：线程池回落/io_uring/I/O Ring） │
├───────────────────────────────────────────────────────────────┤
│ 核心EventLoop·EventLoopGroup·CoroTask· │
│ AsyncSemaphore·AsyncOp·AsyncWrite·ThreadPoolProvider │
├───────────────────────────────────────────────────────────────┤
│ 后端IoUringProvider.h/.cpp（Linux io_uring，可选：CMake │
│ find_library探测到才编译） │
│ IoRingProvider.h/.cpp（Windows I/O Ring，可选：SDK头探测； │
│ 运行时符号解析，旧系统自动降级） │
├───────────────────────────────────────────────────────────────┤
│ 基础base/（tpbase）：IEventPump+EventPump_{epoll,win32}.cpp │
│ ·Log·同步原语·线程安全容器·亲和性（见BASE-DESIGN） │
├───────────────────────────────────────────────────────────────┤
│ 执行threadpool（工作线程池）+liburing/Windows I/O Ring │
│ （内核异步后端，双平台可选） │
└───────────────────────────────────────────────────────────────┘
```

## 3.代码目录结构

> 工程级的完整目录树以根[README.md](../README.md)为准，本节只展开coroio。

```
coroio/——根目录即全部对外API（9个根头中8个由门面CoroIo.h聚合，门面自身除外；无detail/）；仅单一平台存在的后端单列coroio/platform/
├── CMakeLists.txt  STATIC库；liburing/<ioringapi.h> CMake探测后才编译对应后端
├── CoroIo.h  门面头（聚合核心公开头；IoUringProvider不入门面避免硬依赖）
├── IAsyncProvider.h  异步IO后端抽象：submit(std::function<void()>)→future<void>、submitWrite(const std::string&, std::string)→future<size_t>、nativeAsync()
│  ——接口无 done 参数；done 由 AsyncOp/AsyncWrite 适配层合成，submitWrite 由各后端按需走 blockingWrite 阻塞回落（后端接缝的关键）
├── EventLoop.h/.cpp  反应堆：就绪协程队列+base事件泵+单一恢复线程；enqueue/threadId/resumedCount/current
├── EventLoopGroup.h/.cpp  shard分片调度：N个EventLoop+反应堆线程、按key稳定路由、start/stop
├── CoroTask.h  协程包装：泛型T/void、惰性start/startOn、future收割、异常隔离
├── AsyncSemaphore.h  协程感知计数信号量：acquire()/release()，double-check防丢唤醒
├── AsyncOp.h  通用异步可等待体：work交后端、完成经EventLoop恢复（shared状态）
├── AsyncWrite.h  文件写awaitable：走provider.submitWrite接缝（native/回落统一）
├── ThreadPoolProvider.h  IAsyncProvider默认实现：作业派发到threadpool
└── platform/  ——仅单一平台存在、CMake探测后才编译的后端
    ├── IoUringProvider.h/.cpp  liburing(io_uring)：OPENAT→WRITE→CLOSE三段状态机+提交线程
    └── IoRingProvider.h/.cpp  Windows I/O Ring：GetProcAddress 解析 API set 符号，运行时探测支持后走 CreateFileW→BuildIoRingWriteFile→SubmitIoRing→PopIoRingCompletion 原生写（含分块/部分写）；旧系统回落 blockingWrite、不静态链接
base/IEventPump.h  事件泵接口（通用唤醒原语，属base层）
base/platform/EventPump_{epoll,win32}.cpp  其平台实现（platform/内无头文件，CMake择一）
tests/async_file_write.hpp  测试组合件：coroio::testing::writeFileAsync（库外、不参与安装）
tests/coroio_test.cpp  gtest16用例（后端无关，走线程池回落；逐条说明见doc/TESTS.md§4）
tests/coroio_shard_test.cpp  gtest3用例（shard路由、AsyncOp回属、信号量跨shard唤醒；见§8）
tests/coroio_iouring_test.cpp  gtest5用例（Linux 始终构建；运行时不支持则 SKIP）
tests/coroio_ioring_test.cpp  gtest5用例（I/O Ring，SDK探测到才构建；运行时不支持则SKIP）
benchmarks/coroio_bench.cpp  信号量/AsyncOp往返吞吐
examples/integration_async_io.cpp  三模块集成示例（见§10，也注册为ctest用例）
examples/coroio_demo.cpp  20并发写+限流4（write_frame场景）
examples/coroio_iouring_demo.cpp  io_uring后端演示（自动回落）
examples/coroio_ioring_demo.cpp  Windows I/O Ring后端演示（自动回落）
```

## 4.各类详细设计

### 4.1 IEventPump（`base/IEventPump.h`，已迁出coroio）

- **职责**：只提供"阻塞等待一次唤醒/线程安全唤醒"两个原语，是跨平台事件驱动的最小接缝；语义与协程、IO、线程池无关，故归属base层（`tpbase::IEventPump`，详见`doc/BASE-DESIGN.md`）。
- **实现**：`open/close/wake/wait(timeout)`；`tpbase::createEventPump()`由`base/platform/EventPump_epoll.cpp`/`base/platform/EventPump_win32.cpp`各自定义，`base/CMakeLists.txt`按平台择一编译并链接进`tpbase`。
- **语义**：多次wake允许合并为一次wait返回（eventfd计数/auto-reset Event均满足）。
- **扩展点**：接入io_uring时，可派生新泵把CQE轮询并入wait()，或另建provider，本接口不变。

### 4.2 EventLoop（core）

- **职责**：协程反应堆。持有`tpbase::IEventPump`+`queue<coroutine_handle>`+反应堆线程。
- **主循环**：`pump->wait(100ms)`→成批swap就绪队列→逐个`resume()`（在反应堆线程）。
- **enqueue(handle)**：加锁入队+`pump->wake()`；无返回值，循环未运行时也照常入队。
- **生命周期契约**：`stop()`停止反应堆线程；不会恢复那些挂起在await上、等待外部完成回调的协程（它们不会再被enqueue）；但reactor退出前会**drain就绪队列并逐个resume**已入队的句柄，避免"enqueue成功、循环已退出"的续延被静默丢弃。正确用法仍是先`get()`收完任务再`stop()`。
- 移植自Test_asio2的`EpollScheduler::run/notify_resume`，去全局化+平台抽象。
- `EventLoop::current()`：反应堆线程内的 thread_local 指针；`detail::resolveLoop(explicit)` 按"显式注入→当前 shard→进程单例"解析默认恢复 sink。

### 4.2.1 EventLoopGroup（core，shard 分片调度）

- **职责**：持有 N 个`EventLoop`，每个循环一条独立反应堆线程；`start()`等待全部进入running，`stop()`停全部并join。
- **路由**：`shardOf(string_view)`用`std::hash`取模，`shardOf(index)`用整数取模，同一个 key/index 稳定落到同一 shard；`loopFor(key/index)`返回对应循环。
- **恢复归属**：`startOn(group,key/index)`或`startOn(group.loop(...))`投递任务；`AsyncOp`/`AsyncSemaphore`/`AsyncWrite`在协程体内构造时自动解析到当前 shard；`AsyncSemaphore`等待者记录各自 shard，`release()`跨 shard 唤醒时仍回到原反应堆。
- **约束**：`EventLoopGroup`的生命周期必须覆盖所有已投递任务；`stop()`会排空已入队续延，但不恢复仍挂起在外部完成上的协程，调用方需先`get()`收干净。

### 4.3 CoroTask<T>（core）

- **职责**：协程任务包装（对标并泛化Test_asio2的`WriteTask`）。
- **promise**：`std::promise<T> result` + `atomic<bool> finished/started`；`initial_suspend=suspend_always`（惰性）、`final_suspend=suspend_never`。完成序列（`return_value/return_void/unhandled_exception`）：先落结果→`publishFinished()`（release `finished`）→`resumeContinuation()`（取 `continuation`，投回当前 shard 或就地恢复）。
- **帧所有权铁律**（CHANGELOG §1，修复 heap-use-after-free）：**绝不**用对称转移——那会让 `finished` 在 `await_suspend` 内发布，owner 线程看到后立即 `destroy()` 帧，而恢复线程尚在写返回槽。`suspend_never` 下帧由**最后一次 resume 的线程**在 `resume()` 尾部自动释放；`destroyIfSafe()` 只销毁**从未启动**（`started=false`）的帧，`await_resume()` 不再销毁。代价：启动后被永久挂起、无人恢复的帧会泄漏，调用方必须收割（`get()`/`await`），与既有契约一致。`done()` 基于 shared 的 `finished` 原子标志，帧释放后仍可查询。
- **接口**：`start()`（当前线程同步驱动）、`startOn(loop)`（交反应堆）、`get()`、`done()`（**无 `waitFor`**：等待方各自轮询 `done()` 兜底）。`get()` 语义：已完成则取结果/重抛；未完成时调用方需先驱动或等待。（没有`release()`：帧所有权完全由协程机制+上述析构规则管理。）
- void特化：`promise_type::return_void`。
- **⚠生命周期铁律**（写在头文件注释）：lambda协程体经`this`访问【捕获】，`[&]{...}()`的临时闭包在语句结束即析构→后续恢复访问悬垂。**必须让闭包活得比协程久**（具名body），或把数据作为协程【形参】传入（形参入帧，安全）。（本项目测试/示例即因此从`[&]{...}()`立即调用改为具名闭包。）

### 4.4 AsyncSemaphore（core）

- **职责**：协程感知的计数限流（对标Test_asio2 AsyncSemaphore，去g_scheduler全局）。
- **acquire()**→AcquireAwaiter：`await_ready`快路径抢配额；否则`await_suspend`内**double-check**（挂起窗口内配额可能被释放）→挂入waiters或就地恢复。
- **release()**：有等待者则队首直接获得配额并恢复（配额转移，不回滚计数）；否则permits++。
- **恢复sink**：显式注入优先；否则取当前 shard 的反应堆；最后回落进程单例。等待者在`await_suspend`时记录所属 shard，`release()`即使发生在另一个 shard，也把续延投回原反应堆。

### 4.5 AsyncOp<T>+IAsyncProvider（core+interfaces）

- **IAsyncProvider::submit(std::function<void()>)→std::future<void>**：无 done 参数，调用方在任意线程等待 future 即可；done 由 `AsyncOp`/`AsyncWrite` 适配层合成。work的执行位置**取决于后端**：线程池后端把它投到池线程；原生后端（io_uring/I/O Ring）在**调用线程内联**执行提交动作（真正异步的是内核里的IO，不是work函数本身）——因此协程层不应依赖"work在别的线程跑"。`nativeAsync()`供上层探测是否内核级异步。这是**io_uring/I/O Ring的接入接缝**——新增provider实现同接口即可，协程层零改动。
- **AsyncOp<T>**（泛化自AsyncWriteAwaitable）：`co_await`时先把协程句柄写入shared_ptr状态，**再**调用适配层提交的回调（消除"完成先于挂起"竞态）；回调式 done 由适配层合成——`AsyncWrite` 用桥接线程等待 `submitWrite` 的 future，再把结果/异常转成 done 并经 EventLoop 恢复；`await_resume`取值或重抛。
- **ThreadPoolProvider**：默认后端，作业经`ThreadPool::SubmitJob`执行。仅`eNormal`（公共队列+固定线程，适合专用IO池）；`eLongTime` 未暴露给 coroio。

### 4.6 测试组合件（tests/async_file_write.hpp，库外）

- `coroio::testing::writeFileAsync(loop, provider, sem, filename, data)->CoroTask<bool>`：`AsyncWrite+AsyncSemaphore`的薄封装（限流acquire→类型化写→release），源自Test_asio2的write_frame流程，**仅供parity/流控类测试与示例演示**，不属于库层（core）——它只是既有原语的组合演示，生产代码按自身需求直接组合。
- 位置：与被包含它的`tests/coroio_*test.cpp`同目录（测试专用，不参与安装）；测试内以`coroio::testing::writeFileAsync`调用（避免与gtest的`::testing`歧义）。

## 5.关键时序

### 5.1 异步写协程（writeFileAsync）

```mermaid
sequenceDiagram
    participant R as 反应堆(EventLoop)
    participant P as threadpool(后端)
    participant S as AsyncSemaphore
    R->>R: 恢复协程→co_await sem.acquire()
    alt 有配额
        R->>R: 拿到令牌，继续
    else 无配额
        R->>R: await_suspend挂起入waiters
    end
    R->>P: co_await AsyncOp→provider.submit(f)→future，done由适配层合成
    Note over R: 协程挂起，让出反应堆
    P->>P: 工作线程执行阻塞写
    P->>R: 桥接线程 fut.get()→done→state.complete→loop.enqueue(handle)
    R->>R: 恢复协程→await_resume取结果→sem.release()
    R->>S: release唤醒队首等待者(转移配额)→enqueue
    R->>R: 协程co_return→promise置值
```

### 5.2 后端替换接缝

```mermaid
classDiagram
    class IAsyncProvider {
        <<interface>>
        +submit(std::function<void()>)* : future<void>
        +submitWrite(const string&, string)* : future<size_t>
        +nativeAsync() bool
    }
    class ThreadPoolProvider {
        +submit()→future<void>; nativeAsync()=false
    }
    class IoUringProvider {
        +submitWrite(); nativeAsync()=available
    }
    class IoRingProvider {
        +submitWrite(); nativeAsync()=available
    }
    IAsyncProvider <|.. ThreadPoolProvider
    IAsyncProvider <|.. IoUringProvider
    IAsyncProvider <|.. IoRingProvider
```

`AsyncOp`只依赖`IAsyncProvider`，故liburing/Windows I/O Ring后端可平滑接入。

## 6.与Test_asio2的对照与改进

| 维度 | Test_asio2 | coroio |
| --- | --- | --- |
| 平台 | 仅Linux（`#include <sys/epoll.h>`硬编码） | 跨平台，平台差异由CMake选择实现文件 |
| 调度器 | 全局`g_scheduler`单例 | `EventLoopGroup` 提供 N shard 多反应堆、按 key 稳定路由；不显式注入 loop 时取当前 shard，离开反应堆才回落单例 |
| 协程返回 | `WriteTask`（仅bool、terminate） | `CoroTask<T>`泛型、future收割、异常隔离 |
| 信号量 | 依赖全局scheduler唤醒 | 绑定EventLoop sink，double-check防丢唤醒 |
| 文件写 | 专用`AsyncWriteAwaitable` | `AsyncWrite`走`IAsyncProvider::submitWrite`接缝 |
| 驱动方式 | extern C+手动`handle.resume()` | `start()/startOn(loop)`+`get()` |
| 后端 | 写死线程池 | `IAsyncProvider`：liburing(io_uring) 有原生 OPENAT→WRITE→CLOSE 三段状态机；Windows I/O Ring 运行时探测成功后走 CreateFileW→BuildIoRingWriteFile→SubmitIoRing→PopIoRingCompletion 原生写（含分块/部分写）。两者只暴露 `static bool supported()` 供探测，调用方据此显式回落 `ThreadPoolProvider` |

## 7.本次发现并修复的真实缺陷

完整清单见 `doc/CHANGELOG.md`。摘要：

1. **协程帧 use-after-free**（跨平台，ASan暴露）：`final_suspend=FinalAwaiter` 对称转移时 `finished` 在 `await_suspend` 内发布，owner 线程据此 `destroy()` 帧，恢复线程尚在写返回槽。→改为 `suspend_never`，帧由恢复线程在 `resume()` 尾部释放，`destroyIfSafe()` 只销毁未启动帧（见§4.3）。
2. **事件泵"先发布、后初始化"data race**（Linux TSan 17处 / Windows 同类）：`open()` 入口即置 `m_open`、随后才建 fd/HANDLE，并发 `wake()` 读写半初始化资源；`EventLoop::running_` 也在 `open()` 之前发布。→`open/close/wake` 加互斥、`m_open` 资源就绪后才发布、`wait()` 取句柄快照；`running_` 移到 `open()` 之后（见§4.1/§4.3）。
3. **线程池关停挂起与动态线程僵尸**：`Shutdown` 只 notify 不置队列 stopped，worker 卡在通用 `condition_variable_any` 限时等待→新增 `StableThread::StopQueue()`；`CanBeShutdown` 未纳入 `eStopped`→缩容后的动态线程永不回收。→两处均已修，动态线程改为**公共队列优先**（先非阻塞取 primary、空闲再限时取 secondary），`m_longQueue` 仍为无写入方的预留接缝（见[TP-DESIGN.md](TP-DESIGN.md)§3.6）。
4. **协程lambda闭包生命周期**（跨平台，Linux/ASan暴露）：`[&]{...}()`立即调用的闭包临时量提前析构，协程在反应堆线程恢复时访问悬垂`this`。→测试/示例改为**具名闭包**并存活至完成；`CoroTask.h`增加生命周期铁律注释。
5. **eLongTime作业搁浅**（threadpool既有bug，被本场景高并发暴露）：辅助队列任务在动态线程被监控回收/缩容时，若无存活动态线程则无人消费（固定线程只读primary）。→缩容策略仅在 `activeThreads==0 && backlog==0` 时返回 `eShrink`（`DefaultScalingStrategy`）；`ThreadPoolProvider`默认投`eNormal`，`eLongTime` 未暴露给 coroio。→修复前压力测试40次约40%挂起；修复后40/40通过。

### 7.1 消毒器用法

并发缺陷（帧 UAF、事件泵 data race）由消毒器定位，复现实验按平台：

- **Linux/WSL TSan**：WSL2 下 TSan 因 ASLR 随机化会误报，需先 `setarch $(uname -m) -R` 关闭 ASLR 再跑；修复前报 17 处 data race，修复后 0。源码无需改动。
- **MSVC ASan**：`/fsanitize=address`。MSVC ASan 与预编译 Google Benchmark 库 ABI 冲突，消毒器构建须 `-DBUILD_BENCHMARKS=OFF`（并用 tests-only 配置）。本轮 `build_asan` 下 6 套件全绿，帧生命周期/事件泵并发用例各 ×20 轮无报告。
- Git Bash 下传递 `/fsanitize=address` 会被误当 Unix 路径转换，需 `export MSYS2_ARG_CONV_EXCL='*'`；链接测试程序还需把 Windows SDK 的 `bin/<ver>/x64`（含 `rc.exe`）加入 PATH。

## 8.已知约束

- 单个`EventLoop`仍只有一个恢复点；通过`EventLoopGroup`横向扩展为多 shard 反应堆，默认 loop 在反应堆线程内解析到当前 shard。旧代码不显式注入 loop 且不在任何反应堆线程上调用时，仍回落进程单例。
- **lambda协程体**要求闭包存活到协程完成（见4.3铁律）；`tests/coroio_test.cpp`的`CoAwaitChaining`演示的是嵌套协程取值，用了具名闭包，属于另一条路径。
- `nativeAsync()`因后端而异：`ThreadPoolProvider`恒false；`IoUringProvider`/`IoRingProvider`返回**运行时可用性**（探测不到系统支持时为false；通过 `static bool supported()` 显式探测，不存在返回 `nullptr` 的工厂）。`IoRingProvider::nativeWriteCount()`可观测已提交的原生写请求数。
- coroio 目录当前无 `LOGx` 调用、未接入 `tplog`（与 README 一致："coroio尚未使用LOGx"）；EventLoop 启停、作业统计暂无同源日志输出。

## 9.构建与测试

```bash
cmake -S . -B build   # C++20（根CMakeLists已设CMAKE_CXX_STANDARD 20）
cmake --build build --target tpbase coroio coroio_tests coroio_demo coroio_iouring_demo
./build/artifacts/coroio_tests     # 产物统一落在 ARTIFACT_OUTPUT_DIR（默认 <build>/artifacts）
```

- Windows：`base/platform/EventPump_win32.cpp`（由base的CMake选择）；SDK提供`<ioringapi.h>`时编译`IoRingProvider`+构建`coroio_ioring_tests`/`coroio_ioring_demo`。I/O Ring是Win11+特性，Windows10上 API set 符号探测失败→测试GTEST_SKIP、demo自动回退线程池，程序不会加载失败（全程不静态链接api-ms-win-core-ioring）。探测成功后`submitWrite`走原生写链路，`nativeAsync()`反映完整初始化结果。
- Linux/WSL：`base/platform/EventPump_epoll.cpp`；`find_library(uring)`命中才把 `IoUringProvider` 编译为原生实现，否则安全回落。`coroio_iouring_tests` 在 Linux 始终注册，用例内先经 `supported()` 运行时探测：除 `io_uring_queue_init()` 外还会提交 NOP 并带超时等待 CQE，WSL2 等内核禁用 io_uring 的环境会整组 SKIP，不会因 `wait_cqe` 永久阻塞。
- 全量回归（本机Windows/Debug）：base27/threadpool35/dagflow34/coroio18全绿，coroio_iouring5（Linux）全绿；coroio_ioring5（Windows）运行时SKIP（本机为Win10，属预期降级）；随机shuffle×15、4实例并发×12轮、benchmark/20示例×10轮、MSVC ASan帧生命周期与事件泵用例×20轮均0失败/0报告。

---

## 10.三模块集成（`examples/integration_async_io.cpp`）

这是唯一同时踩到三个模块的可运行示例，回答的是"各自单测都绿，合起来是否真的成立"：

```
GenChunks  ──→ WriteShard#0 ─┐
├─→ WriteShard#1 ─┼─→ VerifyFiles  dagflow：Wave调度1→3→1，代码断言 maxParallelism>=2
└─→ WriteShard#2 ─┘
```

| 角色 | 承担者 | 关键点 |
| --- | --- | --- |
| 编排 | dagflow | `gen→3×写分片→verify`的DAG、黑板参数（`ChunkStore`/`IoRuntime`）、`TimingRecorder`拦截器、`lastReport()`、带性能标注的`DagDump::toDot` |
| 异步IO | coroio | 每个写节点内部`writeChunk()`协程：`AsyncSemaphore.acquire→AsyncWrite→release`；`EventLoopGroup`开3个 shard，各写节点的续延回到所属反应堆线程 |
| 执行 | threadpool | **两套池分离**：流水线自带`CpuBound()`计算池；协程后端`ThreadPoolProvider`走独立的`IoBound()`池 |

三个必须讲清的设计约束（示例里都有对应注释）：

1. **为什么分池**：DAG节点会在自己的线程上阻塞等待协程结果。若协程的IO作业投回同一个池，高峰时"等待者占满线程、被等待者排在队列里"会自饥饿。分开后实测互不干扰（代码断言 io pool `submitted>=12`；未对计算池作业数做统计断言）。
2. **协程生命周期**：`writeChunk()`用**具名函数+形参传数据**，不用`[&]`闭包立即调用——这是本项目修过的真实缺陷（闭包临时量提前析构→反应堆线程恢复时悬垂）。节点又在`run()`内把所有任务`get()`收干净才返回，因此`EventLoop::stop()`时没有挂起协程。
3. **后端可替换**：`provider`只是`IAsyncProvider`的一个实现。换成`IoUringProvider`（Linux）或`IoRingProvider`（Windows）时，三个节点与协程代码一行都不用改，只有`nativeAsync()`变true、写入进入对应原生写状态机。

运行输出（Windows/Linux一致）：`dag=OK`、`tasks started=5completed=5failed=0`、`ok=12fail=0peak_inflight=4（=上限，限流生效）`、`reactor_resumed>0`，退出码即断言结果。

已注册为ctest用例`integration_async_io`。（"双平台60连跑0失败"为历史运行记录，非代码强制断言。）

---

## 附：与其它文档的关系

- `../README.md`——工程总览与权威目录树（四层职责、角色目录判据）
- `doc/BASE-DESIGN.md`——base基础设施层（coroio的事件泵`IEventPump`、日志、同步原语住这里）
- `doc/PACKAGING.md`——打包部署（安装布局、`find_package`消费、单include根）
- `doc/TP-DESIGN.md`——threadpool设计书（coroio的执行后端）
- `doc/DF-DESIGN.md`——dagflow设计书（DAG调度，同样以threadpool为引擎）
