# async_workflow_dev 跨平台 C++20 并发基础库：**线程池+DAG调度+协程异步IO**，四层职责清晰分离，可整体使用，也可只取其中一层。
Windows（MSVC）与Linux/WSL（GCC）双平台同源构建，平台差异收束在CMake与各模块的`platform/`目录；业务源码（platform/ 之外）不写平台宏。

| 模块 | CMake 目标 | 门面头 | 命名空间 | 职责 |
| --- | --- | --- | --- | --- |
| `base` | `Tp::base`（`tpbase`） | `base/Base.h` | `tpbase`/`tplog`/`tpaffinity` | 通用基础设施：日志、分支预测宏、同步原语、线程安全容器、CPU亲和性、跨平台事件唤醒、小工具 |
| `threadpool` | `Tp::threadpool` | `threadpool/ThreadPool.h` | 全局（`ThreadPool`/`ThreadPoolConfig`） | 线程池：分派/调度/伸缩三类策略、固定+动态线程、工作窃取、监控统计、线程访问者 |
| `dagflow` | `Tp::dagflow` | `dagflow/DagFlow.h` | `dagflow` | DAG计算调度：图构建、组构件（组/单选/谓词/多数/栅栏）、元素级超时、运行控制、拦截器、DOT可视化 |
| `coroio` | `Tp::coroio` | `coroio/CoroIo.h` | `coroio` | C++20协程异步IO：`EventLoopGroup` shard分片反应堆、`CoroTask`、协程限流、`AsyncOp/AsyncWrite`、io_uring/Windows I/O Ring原生写路径 |

依赖方向单向，可传递不可逆流；`base←threadpool←{dagflow,coroio}`

---

## 目录结构（本文件是唯一权威描述）

结构规则只有三条：

1. **子目录按"角色"划分，且最多一层**。不再有`core/interfaces/strategies/nodes/scheduler/monitor/data/queue/util/`这种按类型分类的旧两级目录（四模块内部27个目录→8个）。
2. **唯一的include根=工程根**，项目内引用一律带模块前缀：`#include "threadpool/detail/MyTask.h"`。源码树与安装树同构，同一写法在构建前后都成立。
3. **每个模块一个门面头**，三方通常只include门面：`Base.h`/`ThreadPool.h`/`DagFlow.h`/`CoroIo.h`。

```
async_workflow_dev/
├── CMakeLists.txt  根构建：子目录顺序、选项、install/EXPORT、CTest
├── .clang-format  统一风格（ColumnLimit120、4空格、Custom braces；基线版本clang-format18，可用`--target format`重排）
├── .gitignore  忽略build*/、external/下载产物
├── MyThread_dev.code-workspace  Linux(WSL)工作区：clangd指向build_linux的编译数据库
├── scripts/  WSL环境检查与一键构建：wsl_env.sh（依赖准备）、wsl_build.sh（配置/构建/CTest）

├── base/  ── 通用基础设施（Tp::base）
│   ├── CMakeLists.txt  Tp::base目标：宏注入、平台源文件选择
│   ├── Base.h  门面（便利聚合）
│   ├── Log.h  tplog：LOGT/LOGD/LOGI/LOGW/LOGE/LOGC，spdlog可选、printf回落
│   ├── CompilerHints.h  LIKELY/UNLIKELY（TP_COMPILER_MSVC由CMake注入）
│   ├── TSynchronize.h  TSpinLock、TSemaphore
│   ├── LifetimeGuard.h  析构回调守卫make_guard()/dismiss()，异常不外泄
│   ├── ThreadAffinity.h  tpaffinity：CPU亲和性与线程优先级（跨平台接口）
│   ├── IEventPump.h  tpbase::IEventPump：open/close/wake/wait+createEventPump()

│   ├── Random.h  Stopwatch.h  线程安全随机数、计时秒表
│   ├── LruCache.h  Trie.h  UniqueVector.h  通用容器
│   ├── Distance.h  欧氏/余弦/曼哈顿+DistanceCalculator（批量）
│   ├── queue/  成套容器族：ThreadSafeDeQueue/TPriorityQueue/
│   │   CircularQueue/TRingBufferQueue（文件名与类名一致）
│   └── platform/  仅平台实现单元，**无头文件**：
│       EventPump_{epoll,win32}.cpp、ThreadAffinity_{win,posix}.cpp

├── threadpool/  ── 线程池（Tp::threadpool）
│   ├── CMakeLists.txt  Tp::threadpool目标
│   ├── ThreadPool.h/.cpp  门面：SubmitJob/Flush/ForeachThread/Shutdown/GetStatistics
│   ├── ThreadPoolConfig.h/.cpp  配置（流式setter）+预设CpuBound/IoBound+ThreadPoolContext
│   ├── IDispatchStrategy.h  分派策略接口（路由键→线程下标）
│   ├── ISchedulingStrategy.h  公共队列调度接口
│   ├── IScalingStrategy.h  扩缩容接口（ScalingAction::eNone/eExpand/eShrink）
│   ├── IThreadPoolMediator.h  线程↔池中介（取任务、取同伴）
│   ├── ITaskForwardProxy.h  任务状态+future代理
│   ├── IThreadVisitor.h  线程访问者（做亲和性/优先级定制）
│   ├── WorkerSnapshot.h  维测快照：WorkerActivity/WorkerSnapshot/WorkerProbe

│   ├── strategies/  8类内置策略实现（调度4/分派3/伸缩1），对外但成套
│   └── detail/  不对外：MyTask、TPriority、LivedThreadBase、StableThread、VariableThread

├── dagflow/  ── DAG计算调度（Tp::dagflow）
│   ├── CMakeLists.txt  Tp::dagflow目标
│   ├── DagFlow.h  门面（实测外部只include这一颗）
│   ├── DagPipeline.h/.cpp  构图+执行+监控入口
│   ├── IDagTask.h  IPeriodicJob.h  扩展接口
│   ├── DagStatus.h  ScheduleMode.h  状态契约/Wave·Dynamic模式
│   ├── DagTask.h  PeriodicJob.h  任务基类（operator>>语法糖）/周期任务机制
│   ├── RunContext.h  ParamStore.h  MessageQueue.h  DagReport.h  TaskInterceptor.h
│   ├── nodes/  5个组构件（组/单选/谓词/多数/栅栏）
│   ├── monitor/  3个可选诊断件（DagAnalyzer/DagDump/TimingRecorder）
│   ├── detail/  实现细节：DagScheduler/RunControl/RunCounters
│   └── README.md  模块入口简介（指向设计文档与测试用例说明）

├── coroio/  ── 协程异步IO（Tp::coroio）
│   ├── CMakeLists.txt  Tp::coroio目标：平台后端探测与原生实现开关
│   ├── CoroIo.h  门面
│   ├── IAsyncProvider.h  后端接缝：submit/submitWrite/nativeAsync
│   ├── EventLoop.h/.cpp  反应堆：就绪协程队列+base事件泵+单一恢复线程
│   ├── EventLoopGroup.h/.cpp  shard分片调度：N个反应堆线程+按key稳定路由
│   ├── CoroTask.h  协程包装（泛型、惰性、future收割、异常隔离）
│   ├── AsyncSemaphore.h  协程感知计数限流（double-check防丢唤醒）
│   ├── AsyncOp.h  AsyncWrite.h  通用异步可等待体/文件写awaitable
│   ├── ThreadPoolProvider.h  默认后端（作业派发到threadpool）

│   └── platform/  两个后端.cpp始终编译为"安全不可用"，CMake探测成功才用私有宏启用原生实现：
│       IoUringProvider（Linux：find_library(uring)+liburing.h）、IoRingProvider（Windows：ioringapi.h）

├── tests/  gtest：base_test/threadpool_test/dagflow_test/
│   coroio_test/coroio_shard_test/coroio_iouring_test/coroio_ioring_test（+async_file_write.hpp测试组合件、smoke.cpp不依赖gtest）
│   + CMakeLists.txt（gtest依赖探测与测试注册）
├── examples/  20个示例：<模块>_<主题>.cpp；跨模块的以integration_开头（+CMakeLists.txt）
├── benchmarks/  google benchmark：<模块>_bench.cpp（+CMakeLists.txt）
├── config/  artifact.hpp+configure_file模板+find_package入口模板
├── doc/  文档（见下表）
└── external/  脚本生成的构建期依赖（gitignore）：gtest/gtest_main与benchmark/benchmark_main静态库
    + gtest/benchmark/spdlog头文件（spdlog为header-only，不构建gmock）
    + README.md、build_linux_deps.sh、build_windows_deps.bat
```

角色目录的判据：**用户会不会在自己的代码里include/命名它**。会→模块根或对外成套目录；只是被公开头依赖到→`detail/`；只在单一平台存在→`platform/`。

## 构建与测试

WSL/Linux 推荐一键流程（脚本只准备环境与构建，不改业务源码；使用`external/src`本地源码避免联网）：

```bash
scripts/wsl_env.sh --install          # 首次配置；已装工具可去掉 --install
scripts/wsl_build.sh --config Debug   # 默认构建目录 build_linux，自动执行 CTest
# 常用选项：--config Release、--jobs N、--clean、--install-prefix DIR
# 只检查环境不构建：scripts/wsl_env.sh --force
```

通用手动流程：

```bash
cmake -S . -B build  # Windows:VS生成器；Linux:默认Makefile
cmake --build build --config Debug
ctest --test-dir build -C Debug  # 7条：五套单测+原生后端测试(按探测)+跨三模块的集成示例(1条)
# 每个用例在测什么，见doc/TESTS.md（含--gtest_filter用法与已知覆盖缺口）
```

| 选项 | 作用 |
| --- | --- |
| `BUILD_TESTING` | CTest总开关（默认ON，由`include(CTest)`引入） |
| `BUILD_TESTS`/`BUILD_BENCHMARKS` | 是否构建gtest/benchmark目标（默认ON/OFF） |
| `BUILD_EXAMPLES` | 是否构建20个示例（默认ON） |
| `TP_GTEST_SOURCE_DIR`/`TP_BENCHMARK_SOURCE_DIR` | 离线时指定已解压的第三方源码目录，否则自动下载（脚本产物在`external/src/`） |
| `TP_ENABLE_SPDLOG` | `base/Log.h`用spdlog还是printf回落（默认ON；宏随包导出，两侧必须一致） |
| `TP_INSTALL_SPDLOG` | 安装时是否随包投递`external/include/spdlog`（默认ON） |
| `TP_INSTALL`/`TP_PACKAGE_VERSION` | 是否生成install/EXPORT规则、包版本号 |
| `ARTIFACT_OUTPUT_DIR` | 示例/测试运行产物目录（CMake缓存变量，默认`<build>/artifacts`，配置期用`-DARTIFACT_OUTPUT_DIR=...`覆盖；同时注入为`ASYNC_WORKFLOW_ARTIFACT_DIR`编译期常量） |

平台能力（源码零平台宏，全由CMake探测）：

| 平台 | 事件泵 | 内核异步后端 | 可选依赖 |
| --- | --- | --- | --- |
| Windows | `base/platform/EventPump_win32.cpp`（auto-reset Event） | `IoRingProvider`（SDK头+运行时`GetProcAddress`探测；支持则走CreateFileW→BuildIoRingWriteFile原生写，否则回落线程池） | — |
| Linux/WSL | `base/platform/EventPump_epoll.cpp`（epoll+eventfd） | `IoUringProvider`（头/库命中才编译原生实现，另做 NOP 运行时探测；内核不支持则回落线程池） | liburing |

## 给三方使用

```bash
cmake --install build --config Release --prefix <prefix>
# include/{base,threadpool,dagflow,coroio}+lib/*.lib+.cmake包；外部依赖不随包投递
```

```cmake
find_package(async_workflow_dev REQUIRED)
target_link_libraries(app PRIVATE Tp::coroio)  # 自动级联Tp::threadpool→Tp::base→Threads
```

细节（导出目标、行尾、`/utf-8`传播、平台后端头的按探测投递）见[doc/PACKAGING.md](doc/PACKAGING.md)。

## 文档索引

| 文档 | 内容 |
| --- | --- |
| [doc/BASE-DESIGN.md](doc/BASE-DESIGN.md) | base层：归属判据、迁移清单（原路径→现路径）、构建配置为何随头文件下沉 |
| [doc/TP-DESIGN.md](doc/TP-DESIGN.md) | threadpool：策略体系、固定/动态线程、工作窃取、伸缩与监控、取消语义 |
| [doc/DF-DESIGN.md](doc/DF-DESIGN.md) | dagflow：图构建、Wave/Dynamic、超时三策略、运行控制、可视化与监控 |
| [doc/CI-DESIGN.md](doc/CI-DESIGN.md) | coroio：反应堆模型、协程生命周期铁律、后端接缝、§10三模块集成 |
| [doc/PACKAGING.md](doc/PACKAGING.md) | 打包部署：布局规则、install/EXPORT、find_package消费、踩坑记录 |
| [doc/TESTS.md](doc/TESTS.md) | **127个测试用例逐条说明**：每个用例的目的（多数含失败后果）、运行方式、已知覆盖缺口 |
| [dagflow/README.md](dagflow/README.md) | dagflow模块入口简介 |

## 代码约定

- 成员`m_`前缀；方法PascalCase（STL风格的容器接口例外，如`push_back`/`try_pop_front`）；类型`T`前缀或裸名，接口一律`I`前缀。
- 头文件一律`#pragma once`；公开头可依赖`detail/`头（随包投递但标注不保证跨版本兼容）。
- 日志统一走`base/Log.h`的`LOGx("模块名",...)`；当前实际tag为`Base`/`ThreadPool`/`DagFlow`（coroio尚未使用LOGx）。
- 平台差异只写在CMake（选源文件）与`platform/`目录内，业务源码不出现平台宏。
- 风格基线：**clang-format18**（WSL）。重排命令`cmake --build build --target format`
  （构建期会探测版本，非18时给出告警）；配置里三处刻意偏离LLVM默认的理由写在`.clang-format`头部注释。
