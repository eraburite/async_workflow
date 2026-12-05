#pragma once

// TP_COMPILER_MSVC 由 base/CMakeLists.txt PUBLIC 注入（源码内不写平台宏）。
#ifndef TP_COMPILER_MSVC
#define TP_COMPILER_MSVC 0
#endif

#if TP_COMPILER_MSVC
#define LIKELY(x)   (x)
#define UNLIKELY(x) (x)
#else
#define LIKELY(x)   __builtin_expect(!!(x), 1)
#define UNLIKELY(x) __builtin_expect(!!(x), 0)
#endif
