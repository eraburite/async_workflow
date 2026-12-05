#!/usr/bin/env bash
# WSL/Linux 环境检查与依赖准备。只检查/准备环境，不改动业务源码。
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
EXTERNAL="$ROOT/external"

INSTALL_DEPS=0
FORCE=0
JOBS="${JOBS:-$(nproc 2>/dev/null || echo 4)}"

usage() {
    cat <<'EOF'
用法: scripts/wsl_env.sh [选项]

选项:
  --install    用 sudo apt-get 安装缺失的基础工具；clang-format-18/liburing-dev 尽力安装
  --force      非 WSL 环境也继续执行
  -h, --help   显示帮助

环境变量:
  JOBS         external 依赖编译并行度（默认 nproc）
EOF
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --install) INSTALL_DEPS=1 ;;
        --force) FORCE=1 ;;
        -h|--help) usage; exit 0 ;;
        *) echo "[error] 未知参数: $1" >&2; usage >&2; exit 2 ;;
    esac
    shift
done

if ! grep -qi microsoft /proc/version 2>/dev/null && [[ "$FORCE" -eq 0 ]]; then
    echo "[warn] 当前似乎不是 WSL；纯 Linux 可加 --force 继续执行。" >&2
fi

have() { command -v "$1" >/dev/null 2>&1; }

version_ge() {
    local got="$1" want="$2"
    [[ "$(printf '%s\n%s\n' "$want" "$got" | sort -V | head -n1)" == "$want" ]]
}

check_tools() {
    missing=()
    local c cmake_ver gcc_major

    for c in cmake g++ make git tar; do
        have "$c" || missing+=("$c")
    done
    if ! have curl && ! have wget; then
        missing+=("curl|wget")
    fi
    if ! have ninja && ! have make; then
        missing+=("ninja|make")
    fi

    if have cmake; then
        cmake_ver="$(cmake --version | head -n1 | awk '{print $3}')"
        version_ge "$cmake_ver" "3.22" || missing+=("cmake>=3.22 (found $cmake_ver)")
    fi
    if have g++; then
        gcc_major="$(g++ -dumpversion | cut -d. -f1)"
        [[ "$gcc_major" -ge 10 ]] || missing+=("g++>=10 (found $gcc_major)")
    fi
}

check_tools

if (( ${#missing[@]} > 0 )); then
    echo "[info] 缺失或版本不足: ${missing[*]}"
    if (( INSTALL_DEPS )); then
        echo "[info] 执行 apt 安装基础工具..."
        sudo apt-get update
        sudo apt-get install -y \
            build-essential cmake ninja-build curl wget ca-certificates git tar pkg-config
        # 可选工具：失败不阻断，构建会自动降级。
        sudo apt-get install -y liburing-dev || true
        sudo apt-get install -y clang-format-18 || true
        check_tools
    fi
fi

if (( ${#missing[@]} > 0 )); then
    echo "[error] 环境仍不完整: ${missing[*]}" >&2
    echo "[hint] 可执行: scripts/wsl_env.sh --install" >&2
    exit 1
fi

GTEST_SRC="$EXTERNAL/src/googletest-1.18.0"
BENCH_SRC="$EXTERNAL/src/benchmark-1.10.0"
SPDLOG_INC="$EXTERNAL/include/spdlog"

if [[ ! -d "$GTEST_SRC" || ! -d "$BENCH_SRC" || ! -d "$SPDLOG_INC" ]]; then
    echo "[info] external 源码不完整，准备第三方依赖..."
    [[ -f "$EXTERNAL/build_linux_deps.sh" ]] || { echo "[error] 缺少 $EXTERNAL/build_linux_deps.sh" >&2; exit 1; }
    JOBS="$JOBS" bash "$EXTERNAL/build_linux_deps.sh"
else
    echo "[info] external 源码已就绪:"
    echo "       gtest    = $GTEST_SRC"
    echo "       benchmark= $BENCH_SRC"
    echo "       spdlog   = $SPDLOG_INC"
fi

echo "[info] WSL 环境就绪"
echo "       root     = $ROOT"
echo "       cmake    = $(cmake --version | head -n1)"
echo "       compiler = $(g++ --version | head -n1)"
if have ninja; then
    echo "       generator= Ninja"
else
    echo "       generator= Unix Makefiles"
fi
if have clang-format-18; then
    echo "       format   = clang-format-18"
else
    echo "       format   = 未安装 clang-format-18（仅 --target format 需要）"
fi
if dpkg -s liburing-dev >/dev/null 2>&1; then
    echo "       io_uring = liburing-dev 已安装（运行时仍可能禁用，代码会安全回落）"
else
    echo "       io_uring = 未安装 liburing-dev（原生后端不编译，回落线程池）"
fi
echo "[next] scripts/wsl_build.sh --config Debug"
