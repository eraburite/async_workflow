# 打包部署（Packaging&Deployment）

> 目标：三方拿到一份安装树后，**一个`-I`、一次`find_package`、一行`target_link_libraries`**就能用。
> 本文是四模块"内部平铺"布局的理由与产物说明；分层判据见[BASE-DESIGN.md](BASE-DESIGN.md)。

---

## 1. 布局约定：对外API平铺，实现细节收进detail/

```
源码树                                       安装树（--prefix=<p>）
async_workflow_dev/                          <p>/
├── base/                                    ├── include/
│   ├── *.h  13单件头                        │   ├── base/  13+queue/4
│   ├── queue/  4头                          │   ├── threadpool/  8+strategies/8+detail/5
│   └── platform/  4cpp（无头）              │   ├── dagflow/  13+nodes/5+monitor/3+detail/3
├── threadpool/                              │   ├── coroio/  9+platform/1
│   ├── *.h+*.cpp  8h+2cpp                   │   └── spdlog/（随包投递，见§4）
│   ├── strategies/  8h+8cpp                 ├── lib/  tpbase.lib threadpool.lib dagflow.lib coroio.lib
│   └── detail/  5h+3cpp                     └── lib/cmake/async_workflow_dev/
├── dagflow/                                     ├── async_workflow_devConfig.cmake
│   ├── *.h+*.cpp  13h+1cpp                      ├── async_workflow_devConfigVersion.cmake
│   ├── nodes/  5h+5cpp                          └── async_workflow_devTargets.cmake(+ -debug/-release)
│   ├── monitor/  3h+2cpp
│   └── detail/  3h+1cpp
├── coroio/
│   ├── *.h+*.cpp  9h+2cpp
│   └── platform/  2h+2cpp
└── config/tests/benchmarks/examples/doc/external/
```

三条硬规则：

1. **模块内最多一层子目录，且子目录按"角色"而非"类型"划分**（四模块内部27个旧目录→8个）：

| 位置 | 含义 | 有谁 |
| --- | --- | --- |
| `<module>/*.h` | 对外核心：门面、纯虚接口、用户天天命名的类型 | 四模块都有 |
| `<module>/strategies/`、`<module>/nodes/`、`<module>/queue/` | 对外但**成套**的可替换实现集：配置/构图/选容器时挑一个，不会只碰一个文件 | threadpool（8类策略）、dagflow（5个组构件）、base（4个容器） |
| `<module>/monitor/` | 对外但**整套接入**的可选工具（要么都用要么都不用） | dagflow（DagAnalyzer/DagDump/TimingRecorder） |
| `<module>/platform/` | **仅单一平台存在**的实现：CMake探测/择一编译 | base（4个.cpp，无头文件）、coroio（io_uring/I/O Ring后端） |
| `<module>/detail/` | 不对外：实现细节，不进门面、不保证跨版本兼容 | threadpool（5h+3cpp）、dagflow（3h+1cpp） |

`strategies/`、`nodes/`、`queue/`、`monitor/`、`detail/`、`platform/`都随包投递（门面头会依赖其中的类型），但语义分工明确：前四个是**对外**的成套件（门面已聚合，用户按需选一件），`detail/`与`platform/`不是普通调用方的入口；`base/platform/`里只有.cpp——平台差异被`IEventPump.h`/`ThreadAffinity.h`完全屏蔽，安装后那里没有任何头文件。

2. **唯一include根=工程根**，项目内引用一律带模块前缀：`#include "threadpool/strategies/HashStripingStrategy.h"`、`#include "coroio/platform/IoUringProvider.h"`。安装树与源码树同构，因此同一份写法在安装前后都成立（不需要为打包做路径改写）。

3. **每模块一个门面头**：`base/Base.h`、`threadpool/ThreadPool.h`、`dagflow/DagFlow.h`、`coroio/CoroIo.h`。三方通常只include门面，按需再引单件。

为什么不保留`core/`+`public/`的两级划分：本工程的头文件本就是可公开使用的（示例与测试直接`#include "dagflow/RunContext.h"`），拆public/private只会把一次目录搬迁变成一次可见性审计，收益留给后续真正做API冻结时再做。

## 2. CMake产物

四份模块`CMakeLists.txt`（`base/`、`threadpool/`、`dagflow/`、`coroio/`）各自：

```cmake
target_include_directories(<t> PUBLIC
    "$<BUILD_INTERFACE:${CMAKE_SOURCE_DIR}>"   # 构树内
    "$<INSTALL_INTERFACE:include>")            # 安装后→<prefix>/include
add_library(Tp::<name> ALIAS <name>)           # 工程内也用命名空间名
```

根`CMakeLists.txt`（`option(TP_INSTALL ON)`）：`install(TARGETS…EXPORT async_workflow_devTargets)`+头文件投递+`install(EXPORT async_workflow_devTargets NAMESPACE Tp::)`+`config/async_workflow_devConfig.cmake.in`经`configure_package_config_file`生成入口，`write_basic_package_version_file`用`TP_PACKAGE_VERSION`（默认1.0.0）做版本匹配。头文件投递按"角色"区别对待，不是一句`install(DIRECTORY…)`全包：

```cmake
install(DIRECTORY base threadpool dagflow coroio DESTINATION include
    FILES_MATCHING PATTERN "*.h" PATTERN "platform" EXCLUDE)  # 先整体排除平台后端
# 后端头按探测结果单独投递（写在 coroio/CMakeLists.txt，用 TP_INSTALL 保护）：
if(COROIO_LIBURING_LIBRARY AND COROIO_LIBURING_INCLUDE_DIR)  # Linux: find_library(uring)+find_path(liburing.h)
    install(FILES coroio/platform/IoUringProvider.h DESTINATION include/coroio/platform)
endif()
if(COROIO_IO_RING_HEADER_FOUND)  # Windows: include windows.h 后 check_cxx_source_compiles(ioringapi.h)
    install(FILES coroio/platform/IoRingProvider.h DESTINATION include/coroio/platform)
endif()
```

两个后端 `.cpp` 始终以"安全不可用"形式参与编译，探测成功才通过私有宏 `COROIO_HAS_IO_URING`/`COROIO_HAS_IO_RING` 启用原生实现，探测失败安全回落到线程池；io_uring 编译期命中后还会做 NOP 运行时探测，内核禁用时同样回落。`detail/`与`strategies/`随目录一并装出（公开头依赖其中的类型）；`platform/`必须按探测结果筛选——把没编译的后端头装出去，等于给消费方一个"能include、链接不上"的API（Linux包会带Windows的`IoRingProvider.h`，反之亦然）。gtest/benchmark 仅为构建期依赖，已通过 `INSTALL_GTEST=OFF`、`BENCHMARK_ENABLE_INSTALL=OFF` 阻止其向本工程安装前缀投递。导出名对齐：`set_target_properties(tpbase PROPERTIES EXPORT_NAME base)`，故构树内外都是同一组名字`Tp::base/Tp::threadpool/Tp::dagflow/Tp::coroio`。

## 3. 三方消费

```bash
cmake -S . -B build && cmake --build build --config Release
cmake --install build --config Release --prefix <prefix>
```

```cmake
# 消费侧
find_package(async_workflow_dev REQUIRED)  # -DCMAKE_PREFIX_PATH=<prefix>
target_link_libraries(app PRIVATE Tp::coroio)  # 自动带上Tp::threadpool、Tp::base、Threads
```

```cpp
#include "threadpool/ThreadPool.h"  // 或 "dagflow/DagFlow.h" / "coroio/CoroIo.h" / "base/Base.h"
```

依赖链由导出目标自动传递：`Tp::coroio→Tp::threadpool→Tp::base→Threads::Threads`；`find_dependency(Threads)`写在Config入口里，消费侧无需自己找线程库。

## 4. 三个必须随包传播的细节（踩过的坑）

- **`/utf-8`（MSVC）**：头文件含中文注释且为UTF-8无BOM。MSVC默认按系统代码页（本机936）解码，会把注释里的多字节序列当成GBK前导字节、吞掉后续行，导致`#if/#endif`配对被破坏（实测三方TU报`C1020意外的#endif`）。修复方式是把`/utf-8`作为`target_compile_options(tpbase PUBLIC $<$<CXX_COMPILER_ID:MSVC>:/utf-8>)`随目标导出，消费侧自动继承，不依赖对方工程配置。

- **`TP_ENABLE_SPDLOG`/`TP_COMPILER_MSVC`必须PUBLIC且不带`BUILD_INTERFACE`**：`base/Log.h`、`base/CompilerHints.h`是纯inline/宏头文件，库本体与消费方TU必须看到同一个宏值，否则同一inline函数出现两份内联体（spdlog版与printf版），链接期任选其一→行为漂移。开启spdlog打包时，`install(DIRECTORY external/include/spdlog…)`由`option(TP_INSTALL_SPDLOG ON)`控制，令包自洽（消费方无spdlog时也可安全回落printf）。

- **绝对路径不外泄**：liburing的`find_library`结果与`external/include`只以`$<BUILD_INTERFACE:…>`暴露。注意静态库的PRIVATE依赖会自动以`$<LINK_ONLY:…>`进导出文件——不包`BUILD_INTERFACE`，构建机的`/…/liburing.so`就被固化进包，换一台机器消费侧链接直接报`No rule to make target '/…/liburing.so'`（本工程实测过这个坑）。所以安装树里改由`async_workflow_devConfig.cmake`在**消费机上**重新`find_library(uring)`并`APPEND`到`Tp::coroio`的`INTERFACE_LINK_LIBRARIES`；本机找不到时只打一条STATUS提示，不走io_uring的用法完全不受影响。推论：直接用装好的`Tp::coroio`通常无需任何额外动作（io_uring后端已在库内，链接依赖在Configure期自动解析）；三方若要自己编译`coroio/platform/IoUringProvider.cpp`，则需自行`find_library(uring)`并链接。Windows I/O Ring后端本就是运行时`GetProcAddress`探测，不静态链接，跨机安全降级。

## 5. 验证方式（本机已跑通）

`ctest`已可用：工程根`include(CTest)`（此前只在`tests/`内include，导致构建根没有`CTestTestfile.cmake`，`ctest`在项目根看到0条测试——`add_test`其实都注册成功了，只是不可见）。现在7条用例双平台全绿：`base_tests/threadpool_tests/dagflow_tests/coroio_tests/coroio_shard_tests/coroio_iouring(_ioring)_tests/integration_async_io`（最后一条是三模块集成示例本体，带断言与退出码）。每个用例的目的与已知覆盖缺口见[TESTS.md](TESTS.md)。除源码树内的4个gtest目标外，另用一份**工程外的最小消费工程**验证部署链：`find_package(async_workflow_dev)`+仅`Tp::*`目标+仅安装树头文件，逐项调用`ThreadSafeDeQueue`、`createEventPump()`（验证tpbase链接）、`Distance`、`ThreadPool::SubmitJob`、`DagPipeline::execute`、`EventLoop+CoroTask+AsyncSemaphore`。

| 平台 | 结果 |
| --- | --- |
| Windows/MSVC 19.43（Debug） | 6/6 OK，`consumer smoke:PASS(0 failures)` |
| Linux/WSL Ubuntu-24.04 GCC 13 | 6/6 OK，同上 |

冒烟工程不入库（放在`build/`下，随`build*/`一起被.gitignore覆盖）；需要长期回归时可将其固化为`tests/consumer_smoke/`并加CI步骤（`cmake --install`→`cmake -S tests/consumer_smoke -B … -DCMAKE_PREFIX_PATH=…`）。
