#!/usr/bin/env bash
# WSL/Linux 一键配置、构建与测试；使用 external/src 下的本地源码，避免联网。
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BUILD_DIR="$ROOT/build_linux"
CONFIG="Debug"
JOBS="${JOBS:-$(nproc 2>/dev/null || echo 4)}"
BUILD_TESTS="ON"
BUILD_BENCHMARKS="ON"
BUILD_EXAMPLES="ON"
RUN_TESTS=1
SKIP_ENV=0
CLEAN=0
INSTALL_PREFIX=""
INSTALL_PREFIX_SET=0

usage() {
    cat <<'EOF'
用法: scripts/wsl_build.sh [选项]

选项:
  --build-dir DIR        构建目录，默认 <root>/build_linux（相对路径按工程根解析）
  --config Debug|Release CMake 构建类型，默认 Debug
  --jobs N               并行度，默认 nproc
  --no-tests             不构建/运行 gtest 与 CTest
  --no-bench             不构建 benchmark
  --no-examples          不构建示例
  --skip-env             跳过 scripts/wsl_env.sh 检查
  --clean                配置前删除构建目录
  --install-prefix DIR   构建后执行安装到指定前缀
  -h, --help             显示帮助

环境变量:
  JOBS                   并行度，默认 nproc
EOF
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --build-dir)
            [[ $# -ge 2 ]] || { echo "[error] --build-dir 需要参数" >&2; exit 2; }
            BUILD_DIR="$2"; shift 2 ;;
        --config)
            [[ $# -ge 2 ]] || { echo "[error] --config 需要参数" >&2; exit 2; }
            CONFIG="$2"; shift 2 ;;
        --jobs)
            [[ $# -ge 2 ]] || { echo "[error] --jobs 需要参数" >&2; exit 2; }
            JOBS="$2"; shift 2 ;;
        --no-tests) BUILD_TESTS="OFF"; RUN_TESTS=0; shift ;;
        --no-bench) BUILD_BENCHMARKS="OFF"; shift ;;
        --no-examples) BUILD_EXAMPLES="OFF"; shift ;;
        --skip-env) SKIP_ENV=1; shift ;;
        --clean) CLEAN=1; shift ;;
        --install-prefix)
            [[ $# -ge 2 ]] || { echo "[error] --install-prefix 需要参数" >&2; exit 2; }
            INSTALL_PREFIX="$2"; INSTALL_PREFIX_SET=1; shift 2 ;;
        -h|--help) usage; exit 0 ;;
        *) echo "[error] 未知参数: $1" >&2; usage >&2; exit 2 ;;
    esac
done

case "$BUILD_DIR" in
    /*) ;;
    *) BUILD_DIR="$ROOT/$BUILD_DIR" ;;
esac

if [[ "$CONFIG" != "Debug" && "$CONFIG" != "Release" ]]; then
    echo "[error] --config 仅支持 Debug|Release，收到: $CONFIG" >&2
    exit 2
fi
if ! [[ "$JOBS" =~ ^[1-9][0-9]*$ ]]; then
    echo "[error] --jobs 必须是正整数，收到: $JOBS" >&2
    exit 2
fi

if (( ! SKIP_ENV )); then
    bash "$ROOT/scripts/wsl_env.sh"
fi

if (( CLEAN )); then
    echo "[info] 清理构建目录: $BUILD_DIR"
    cmake -E remove_directory "$BUILD_DIR"
fi

GEN_ARGS=()
if command -v ninja >/dev/null 2>&1; then
    GEN_ARGS=(-G Ninja)
fi

CMAKE_ARGS=(
    -S "$ROOT"
    -B "$BUILD_DIR"
    -DCMAKE_BUILD_TYPE="$CONFIG"
    -DBUILD_TESTS="$BUILD_TESTS"
    -DBUILD_BENCHMARKS="$BUILD_BENCHMARKS"
    -DBUILD_EXAMPLES="$BUILD_EXAMPLES"
)

GTEST_SRC="$ROOT/external/src/googletest-1.18.0"
BENCH_SRC="$ROOT/external/src/benchmark-1.10.0"
if [[ "$BUILD_TESTS" == "ON" && -d "$GTEST_SRC" ]]; then
    CMAKE_ARGS+=("-DTP_GTEST_SOURCE_DIR=$GTEST_SRC")
fi
if [[ "$BUILD_BENCHMARKS" == "ON" && -d "$BENCH_SRC" ]]; then
    CMAKE_ARGS+=("-DTP_BENCHMARK_SOURCE_DIR=$BENCH_SRC")
fi

echo "[info] CMake 配置: $BUILD_DIR ($CONFIG)"
cmake "${GEN_ARGS[@]}" "${CMAKE_ARGS[@]}"

echo "[info] 构建全部目标，并行度=$JOBS"
cmake --build "$BUILD_DIR" --config "$CONFIG" --parallel "$JOBS"

if (( RUN_TESTS )) && [[ "$BUILD_TESTS" == "ON" ]]; then
    echo "[info] CTest"
    ctest --test-dir "$BUILD_DIR" -C "$CONFIG" --output-on-failure
fi

if (( INSTALL_PREFIX_SET )); then
    echo "[info] 安装到: $INSTALL_PREFIX"
    cmake --install "$BUILD_DIR" --config "$CONFIG" --prefix "$INSTALL_PREFIX"
fi

echo "[done] WSL 构建完成"
echo "       build dir = $BUILD_DIR"
echo "       config    = $CONFIG"
if (( RUN_TESTS )) && [[ "$BUILD_TESTS" == "ON" ]]; then
    echo "       ctest     = 已执行"
else
    echo "       ctest     = 未执行"
fi
