# external/ —— 第三方依赖（脚本生成，产物不入库）

目录按角色划分，与 README 权威树一致：

```
external/
├── build_linux_deps.sh    Linux/WSL：下载并编译静态库
├── build_windows_deps.bat Windows：下载并编译静态库
├── src/                   下载的源码与构建目录（gitignore）
├── include/               头文件：gtest/benchmark/spdlog（gitignore；spdlog为header-only，无gmock）
└── lib/                   静态库：gtest/gtest_main/benchmark/benchmark_main（gitignore）
```

依赖版本（与 doc/TP-DESIGN.md §1.3 一致）：

| 依赖 | 版本 | 用途 |
| --- | --- | --- |
| GoogleTest | 1.18.0 | 单元测试 |
| Google Benchmark | 1.10.0 | 性能基准 |
| spdlog | 1.15.3 | 可选日志（header-only） |

脚本只负责"准备源码和库"，不参与工程构建；gtest/benchmark 仅是构建期依赖，不会随工程安装前缀投递。顶层的 `scripts/wsl_env.sh` 会在源码缺失时调用本脚本，`scripts/wsl_build.sh` 会把这里的源码目录直接传给 CMake，因此 WSL/Linux 下一键构建无需联网。根 `CMakeLists.txt` 默认用 FetchContent 拉取同版本源码；离线时也可手动把脚本解压后的源码目录传给 CMake：

```bash
cmake -S . -B build \
  -DTP_GTEST_SOURCE_DIR=external/src/googletest-1.18.0 \
  -DTP_BENCHMARK_SOURCE_DIR=external/src/benchmark-1.10.0 \
  -DBUILD_TESTS=ON -DBUILD_BENCHMARKS=ON
```

`external/include/spdlog` 存在时，`base` 以 `BUILD_INTERFACE` 暴露该路径，`base/Log.h` 通过 `__has_include` 自动切换；安装时由 `TP_INSTALL_SPDLOG` 决定是否随包投递。
