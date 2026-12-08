# base 设计文档（通用基础设施层）

> C++20｜跨平台Windows/Linux(WSL)｜目标名`tpbase`｜命名空间前缀`tpbase`/`tplog`/`tpaffinity`
>
> 本文档记录"以子目录作为职责划分第一层级"的整合结果：哪些组件被判定为通用基础设施、
> 它们原先寄居在哪个上层模块、迁移后的路径与引用约定。模块内部只保留"对外API（根目录平铺）
> /实现细节（detail/）"两级。打包部署见[PACKAGING.md](PACKAGING.md)。

---

## 1. 为什么需要base这一层

整合前，三个业务模块各自"借用"彼此的内部件，依赖关系是暗线而非结构：

- `threadpool/util/Log.h`被`dagflow/DagPipeline.cpp`、`coroio/core/EventLoop.cpp`、两个IO Ring provider直接include——日志被threadpool私有命名，其余模块只能"越界取物"；
- `threadpool/queue/*`是纯模板容器（`ThreadSafeDeQueue`、`TPriorityQueue`、`CircularQueue`、`TRingBufferQueue`），参数化于`T/Compare/Lock`，不含任何池概念；
- `threadpool/util/{CompilerHints,TSynchronize,LifetimeGuard,ThreadAffinity}`同理，是编译器/OS/RAII层面的地基；
- `dagflow/contrib/{Random,Stopwatch,LruCache,UniqueVector,Trie,Distance}`在dagflow源码内**零引用**，只有示例与测试用到——典型的"顺手放在别人名下"；
- `coroio/interfaces/IEventPump.h`+`platform/EventPump_{epoll,win32}.cpp`只提供"阻塞等待一次唤醒/线程安全唤醒"两个原语，与协程、IO无关，任何单线程等待模型都能用。

判据（此后新增组件按此归位）：**只要它的语义不依赖"线程池/DAG/协程IO"中任何一方的概念，就住`base/`；反之留在自己的模块内。**反向依赖（base include上层头）在本层被物理隔断。

## 2. 第一层级职责目录（且是唯一一层）

```
async_workflow_dev/
├── base/  通用基础设施（本文档）——不依赖任何上层模块
├── threadpool/  线程池：分派/调度/伸缩策略、线程模型、监控
├── dagflow/  DAG计算调度：图构建、组构件、拦截器、可视化
├── coroio/  协程异步IO：反应堆、CoroTask、AsyncOp、IO后端接缝
├── config/  构建期配置（artifact模板+find_package入口模板）
├── tests/  测试（含测试专用组合件async_file_write.hpp）
├── benchmarks/  基准
├── examples/  示例
├── doc/  文档（BASE/TP/DF/CI/PACKAGING）
└── external/  第三方依赖（gtest/benchmark/spdlog，脚本生成）
```

四个库模块**内部取消按类型分类的旧二级目录**（`core/interfaces/strategies/nodes/scheduler/monitor/data/queue/util/event/container/…`），只保留两级：

| 位置 | 含义 | 例 |
| --- | --- | --- |
| `<module>/*.h` | **对外API**：门面、纯虚接口（`I*.h`）、用户会命名/选择的类型 | `threadpool/ThreadPool.h`、`dagflow/RunContext.h`、`base/Log.h` |
| `<module>/strategies/`、`nodes/`、`queue/` | 对外但**成套**的可替换实现集（按分派策略/构图语义/并发形态挑一个） | `threadpool/strategies/HashStripingStrategy.h`、`dagflow/nodes/TaskGroup.h`、`base/queue/ThreadSafeDeQueue.h` |
| `<module>/platform/` | 仅单一平台存在的实现（CMake探测/择一编译） | `base/platform/EventPump_epoll.cpp`、`coroio/platform/IoRingProvider.h` |
| `<module>/detail/` | **实现细节**：不进门面、不保证跨版本兼容 | `threadpool/detail/MyTask.h`、`dagflow/detail/DagScheduler.h` |

三条判据：

1. **是否被用户命名**——判据是"用户会不会在自己的代码里include/命名它"，而不是"是否被公开头include到"：公开头依赖`detail/`头是允许的（随包投递，但标注不稳定）。
2. **是否成套**——8个策略类是"配置里挑一个"的成套实现，放`strategies/`比在根上铺16个文件更清楚；而接口头`I*.h`使用频率最高、是读者的第一入口，留在根上不进子目录。
3. **是否只在单一平台存在**——`EventPump_epoll.cpp`/`ThreadAffinity_win.cpp`/`IoUringProvider.*`由CMake探测或择一编译，与跨平台头混放会让人误以为它们在所有平台都可用，故收进`platform/`。
   `base/platform/`内**没有任何头文件**（平台差异被`IEventPump.h`、`ThreadAffinity.h`屏蔽）。

据此各模块的子目录：`base/`有`queue/`（4个成套容器）与`platform/`（4个.cpp，**无头文件**）；`threadpool/`有`strategies/`与`detail/`；`dagflow/`有`nodes/`（5个组构件，strategies的对应物）、`monitor/`（3个可选诊断件）与`detail/`，无平台件；`coroio/`只有`platform/`（io_uring/I/O Ring两套后端），没有`detail/`（9个根头中8个由门面聚合，全是公开API）。
四模块内部目录数由整合前的27个降到8个，深度仍为2。

依赖方向单向、可传递不可逆流：

```
    dagflow   coroio
       ↑        ↑
       └───┬────┘
           ↑
      threadpool
           ↑
      base(tpbase)
```

## 3. base目录结构

> 工程级的完整目录树以根[README.md](../README.md)为准，本节只展开base。

```
base/  —— 13个单件头平铺+queue/（成套容器族）+platform/（平台实现）
├── CMakeLists.txt  STATIC库tpbase；13单件头+queue/(4)+platform/(4cpp)；Threads/spdlog开关在此
├── Base.h  门面（便利聚合；单件用途直接include对应头）
├── Log.h  tplog统一日志：LOGT/LOGD/LOGI/LOGW/LOGE/LOGC，
│   spdlog可选（TP_ENABLE_SPDLOG+__has_include），否则printf回落
├── CompilerHints.h  LIKELY/UNLIKELY（TP_COMPILER_MSVC由CMake PUBLIC注入，源码零平台宏）
├── TSynchronize.h  TSpinLock（atomic_flag+yield）、TSemaphore（条件变量计数）
├── LifetimeGuard.h  析构回调守卫make_guard/dismiss，异常不外泄（仅LOGE）
├── ThreadAffinity.h  tpaffinity：CPU亲和性与线程优先级（NativeHandle=uintptr_t）
├── IEventPump.h  tpbase::IEventPump：open/close/wake/wait+createEventPump()工厂
├── Random.h  tpbase::random::rangeInt/uniform（全局引擎+互斥）
├── Stopwatch.h  tpbase::Stopwatch：elapsedMs/elapsedUs
├── LruCache.h  Trie.h  UniqueVector.h  通用容器（单件式，各用各的）
├── Distance.h  欧氏·余弦·曼哈顿+DistanceType+DistanceCalculator（批量）
├── queue/  —— 成套容器族（4个头，按并发形态挑一个，同strategies规则）
│   ├── ThreadSafeDeQueue.h  ThreadSafeDeQueue<T,Lock>：双端、阻塞/限时/try弹出、discardAndCount
│   ├── TPriorityQueue.h  TPriorityQueue<T,Compare,Lock,CV>：优先队列，同三态弹出
│   ├── CircularQueue.h  定容环形队列，满则覆盖最旧并计overrun_counter
│   └── TRingBufferQueue.h  基于CircularQueue的有背压缓冲：push/push_or_replace/push_or_discard
└── platform/  —— 仅平台相关实现单元（无头文件，CMake按平台择一编译）
├── EventPump_epoll.cpp  Linux/WSL：epoll_create1+eventfd+EPOLLET，drain-to-EAGAIN
├── EventPump_win32.cpp  Windows：CreateEventW(auto-reset)+SetEvent/WaitForSingleObject
├── ThreadAffinity_win.cpp  Windows：SetThreadAffinityMask/SetThreadPriority
└── ThreadAffinity_posix.cpp  Linux：pthread_setaffinity_np
```

## 4. 迁移清单

| 原路径 | 新路径 | 命名空间变化 |
| --- | --- | --- |
| `threadpool/util/Log.h` | `base/Log.h` | 无（仍`tplog`） |
| `threadpool/util/CompilerHints.h` | `base/CompilerHints.h` | 无（宏） |
| `threadpool/util/TSynchronize.h` | `base/TSynchronize.h` | 无（全局模板/类，沿用） |
| `threadpool/util/LifetimeGuard.h` | `base/LifetimeGuard.h` | 无（同上） |
| `threadpool/queue/{CircularQueue,ThreadsafeDequeue,ThreadsafePriorityQueue,TRingBufferQueue}.h` | `base/queue/{CircularQueue,ThreadSafeDeQueue,TPriorityQueue,TRingBufferQueue}.h`（后两个**改名以对齐类名**） | 无 |
| `threadpool/util/ThreadAffinity{,_win,_posix}` | `base/`同名 | 无（仍`tpaffinity`） |
| `coroio/interfaces/IEventPump.h` | `base/IEventPump.h` | **`coroio`→`tpbase`** |
| `coroio/platform/EventPump_{epoll,win32}.cpp` | `base/`同名 | **`coroio`→`tpbase`** |
| `dagflow/contrib/{Random,Stopwatch,LruCache,UniqueVector,Trie,Distance}.h` | `base/`同名 | **`dagflow`→`tpbase`** |
| `dagflow/contrib/Contrib.h`（伞形头） | `base/Base.h`（升级为整层门面） | — |
| `threadpool/util/TPriority.h` | `threadpool/detail/TPriority.h`（仍属池，且归实现细节） | 仅服务`MyTask`，是池概念 |

同一次整合里，四个库模块**内部按类型分类的旧目录被取消**（`threadpool/core/`、`dagflow/scheduler/`、`coroio/interfaces/`等27个），改为"模块根=对外API+最多一层按角色的子目录"：`threadpool/core/MyTask.h`→`threadpool/detail/MyTask.h`，`dagflow/scheduler/RunContext.h`→`dagflow/RunContext.h`（对外，故在根），`coroio/interfaces/IAsyncProvider.h`→`coroio/IAsyncProvider.h`。
经核对跨模块**无同名basename**，不存在歧义；include一律改为带模块前缀的根相对路径。

完整的当前目录树以工程根[README.md](../README.md)为准，各模块文档只描述自己那一层。
引用约定（写死在四个模块的CMakeLists）：**唯一的include根是工程根**，全部项目内引用都带模块前缀——`"base/Log.h"`、`"threadpool/detail/MyTask.h"`、`"dagflow/RunContext.h"`、`"coroio/EventLoop.h"`。
不再有"模块内部用相对短路径、跨模块用长路径"的双规则：短路径`"core/MyTask.h"`依赖每个模块目录各自在`-I`上，一旦平铺就失效，而且`core/`、`interfaces/`这种名字在三个模块里都出现过，放进同一条搜索路径必然歧义。
单根+模块前缀既消除了歧义，也让安装布局与源码树同构。
顺带修复的隐患：平铺前`queue/ThreadSafeDeQueue.h`、`queue/TPriorityQueue.h`的include拼写作`ThreadSafeDeQueue.h`/`ThreadSafePriorityQueue.h`（大小写与文件名不符）。
Windows文件系统与WSL的drvfs挂载都不区分大小写，所以一直没炸，但native ext4上会直接编译失败。
后续整理时把这两个**文件名改成与类名一致**（`base/queue/ThreadSafeDeQueue.h`、`base/queue/TPriorityQueue.h`——后者的类本就叫`TPriorityQueue`，旧文件名反而对不上），从源头消除歧义；并逐段校验全工程引号include的大小写与真实文件名完全一致。

## 5. 构建配置为何也一起搬

`threadpool/CMakeLists.txt`里三件与"基础能力"绑定的配置随头文件搬到`base/CMakeLists.txt`（不再分散在三处，三方拿到的导出目标因此自带同一套开关）：

- `TP_COMPILER_MSVC=0/1`：由PRIVATE改**PUBLIC**——`base/CompilerHints.h`是头文件，消费方展开宏时同样需要该定义；
- `option(TP_ENABLE_SPDLOG)`+`TP_ENABLE_SPDLOG=0/1`：日志归属base，开关与`external/include`（spdlog头，仅BUILD_INTERFACE）也归base；宏值本身必须随包导出，否则库与消费方看到的`Log.h`内联体不一致（纯inline头文件的必然要求）；
- `_CRT_SECURE_NO_WARNINGS`：原先coroio单独定义，现集中到base（PUBLIC覆盖全工程），因为`base/Log.h`与各模块的跨平台C调用都依赖它，避免每模块重复声明。

另新增`find_package(Threads REQUIRED)`+`PUBLIC Threads::Threads`：线程/同步原语的地基在base，线程库解析也应在此完成（此前工程内无任何显式pthread链接，靠编译器默认行为兜底）。

## 6. 测试

`tests/base_test.cpp`→目标`base_tests`（ctest同名），26用例，按目录组织。**逐条目的说明见[TESTS.md](TESTS.md)§1**，本节只给分组概览：

| 套件 | 覆盖 |
| --- | --- |
| `CompilerHintsTest` | LIKELY/UNLIKELY不改变语义、括号完整 |
| `LifetimeGuardTest` | 析构执行/dismiss取消/回调异常被吞 |
| `TSynchronizeTest` | 自旋锁互斥（2线程×2万次）、信号量阻塞与限时等待 |
| `QueueTest` | 双端队列FIFO/窃取/限时弹出/stop唤醒/discardAndCount；优先队列排序；环形覆盖；环形缓冲丢弃计数 |
| `EventPumpTest` | open→wake→wait往返、跨线程唤醒、多次wake合并、close |
| `ContainerTest`/`AlgorithmTest` | LRU淘汰、Trie前缀、UniqueVector保序、三距离+批量计算器 |
| `RandomTest` | 边界、区间、并发安全 |
| `TimeTest` | 秒表计时 |

原先这6个工具用例挂在`DagFlowToolsTest`/`DagFlowDistanceCalculatorTest`名下（`dagflow_tests`40→34用例，base_tests+26），职责归属与测试归属现在一致。
全量回归（Windows/MSVC Debug+Linux/GCC WSL双平台）：`base27/threadpool35/dagflow34/coroio18`全绿；Linux另有`coroio_iouring5`（原生io_uring）全绿，Windows`coroio_ioring5`运行时SKIP（Win10无该API set）。

## 7. 有意**没有**搬的东西

- **`coroio::EventLoop`**：语义是"协程反应堆"——持有就绪`coroutine_handle`队列并统一resume。泵（唤醒）通用、循环（协程调度）专属，故只把`IEventPump`下沉，`EventLoop`留在coroio。
- **`dagflow::ParamStore`/`MessageQueue`**：虽形似通用容器，但其契约与DAG运行上下文绑定（`RunContext::param<T>()`取参、`topicQueue<T>`跨任务通信），移出会让dagflow的核心语义散成两截，保留在`dagflow/ParamStore.h`、`dagflow/MessageQueue.h`。
- **`TPriority`**：任务优先级包装，只被`MyTask`使用（队列侧用模板参数`Compare`表达优先级，不需要它），保留在`threadpool/detail/TPriority.h`。
- **上层`T`/`Lock`全局类名**（`ThreadSafeDeQueue`、`TSpinLock`、`LifetimeGuard`等）：本次只做**模块归位与目录扁平化**，不重命名类型或塞进`tpbase::`——那会把一次结构重构放大成全量调用点改动。若后续要统一命名空间，可作为独立小步进行。
