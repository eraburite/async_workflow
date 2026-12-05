#!/usr/bin/env bash
# 准备 GoogleTest / Google Benchmark / spdlog 的源码与静态库到 external/。
# 产物不入库；工程构建默认走 FetchContent，离线时可用 external/README.md 的变量指向这里的源码。
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SRC="$ROOT/src"
INC="$ROOT/include"
LIB="$ROOT/lib"
mkdir -p "$SRC" "$INC" "$LIB"

GTEST_VERSION="1.18.0"
BENCH_VERSION="1.10.0"
SPDLOG_VERSION="1.15.3"
JOBS="${JOBS:-$(nproc 2>/dev/null || echo 4)}"

download() {
    local url="$1" out="$2"
    if command -v curl >/dev/null 2>&1; then
        curl -fsSL "$url" -o "$out"
    elif command -v wget >/dev/null 2>&1; then
        wget -q "$url" -O "$out"
    else
        echo "需要 curl 或 wget" >&2
        exit 1
    fi
}

# ---------- GoogleTest ----------
if [ ! -d "$SRC/googletest-$GTEST_VERSION" ]; then
    download "https://github.com/google/googletest/archive/refs/tags/v${GTEST_VERSION}.tar.gz" \
        "$SRC/googletest.tar.gz"
    tar -xzf "$SRC/googletest.tar.gz" -C "$SRC"
fi
cmake -S "$SRC/googletest-$GTEST_VERSION" -B "$SRC/build-gtest" \
    -DCMAKE_BUILD_TYPE=Release \
    -DBUILD_GMOCK=OFF \
    -Dgtest_force_shared_crt=ON \
    -DCMAKE_ARCHIVE_OUTPUT_DIRECTORY="$LIB"
cmake --build "$SRC/build-gtest" --parallel "$JOBS"
# gtest 1.18 忽略了 CMAKE_ARCHIVE_OUTPUT_DIRECTORY，静态库落在 build-gtest/lib，需归拢到 external/lib
if [ -d "$SRC/build-gtest/lib" ]; then
    cp -f "$SRC"/build-gtest/lib/*.a "$LIB"/ 2>/dev/null || true
fi
cp -R "$SRC/googletest-$GTEST_VERSION/googletest/include/." "$INC/"

# ---------- Google Benchmark ----------
if [ ! -d "$SRC/benchmark-$BENCH_VERSION" ]; then
    download "https://github.com/google/benchmark/archive/refs/tags/v${BENCH_VERSION}.tar.gz" \
        "$SRC/benchmark.tar.gz"
    tar -xzf "$SRC/benchmark.tar.gz" -C "$SRC"
fi
cmake -S "$SRC/benchmark-$BENCH_VERSION" -B "$SRC/build-benchmark" \
    -DCMAKE_BUILD_TYPE=Release \
    -DBENCHMARK_ENABLE_TESTING=OFF \
    -DBENCHMARK_ENABLE_GTEST_TESTS=OFF \
    -DBENCHMARK_ENABLE_INSTALL=OFF \
    -DCMAKE_ARCHIVE_OUTPUT_DIRECTORY="$LIB"
cmake --build "$SRC/build-benchmark" --parallel "$JOBS"
cp -R "$SRC/benchmark-$BENCH_VERSION/include/." "$INC/"

# ---------- spdlog（header-only） ----------
if [ ! -d "$SRC/spdlog-$SPDLOG_VERSION" ]; then
    download "https://github.com/gabime/spdlog/archive/refs/tags/v${SPDLOG_VERSION}.tar.gz" \
        "$SRC/spdlog.tar.gz"
    tar -xzf "$SRC/spdlog.tar.gz" -C "$SRC"
fi
cp -R "$SRC/spdlog-$SPDLOG_VERSION/include/." "$INC/"

echo "external deps ready: include=$INC lib=$LIB"
