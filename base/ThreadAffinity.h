#pragma once

#include <cstdint>

// 平台差异全部收束在 platform/ThreadAffinity_{posix,win}.cpp。
namespace tpaffinity {

using NativeHandle = uintptr_t;

// 当前线程句柄。
NativeHandle CurrentThreadHandle();

// 亲和性用 64 位掩码表示（bit N 对应 CPU N）。
bool SetAffinity(NativeHandle handle, uint64_t cpuMask);
bool SetAffinity(NativeHandle handle, unsigned int cpuId);
uint64_t GetAffinity(NativeHandle handle);

// 优先级：Windows 为 THREAD_PRIORITY_*（-7..7）；POSIX 正数映射实时策略、非正数映射普通策略。
bool SetPriority(NativeHandle handle, int priority);
int GetPriority(NativeHandle handle);

// 便于阅读的别名。
inline bool SetThreadAffinity(NativeHandle handle, uint64_t cpuMask) { return SetAffinity(handle, cpuMask); }
inline bool SetThreadAffinity(NativeHandle handle, unsigned int cpuId) { return SetAffinity(handle, cpuId); }
inline uint64_t GetThreadAffinity(NativeHandle handle) { return GetAffinity(handle); }
inline bool SetThreadPriority(NativeHandle handle, int priority) { return SetPriority(handle, priority); }
inline int GetThreadPriority(NativeHandle handle) { return GetPriority(handle); }

inline bool SetCurrentThreadAffinity(uint64_t cpuMask) { return SetAffinity(CurrentThreadHandle(), cpuMask); }
inline bool SetCurrentThreadAffinity(unsigned int cpuId) { return SetAffinity(CurrentThreadHandle(), cpuId); }
inline uint64_t GetCurrentThreadAffinity() { return GetAffinity(CurrentThreadHandle()); }
inline bool SetCurrentThreadPriority(int priority) { return SetPriority(CurrentThreadHandle(), priority); }
inline int GetCurrentThreadPriority() { return GetPriority(CurrentThreadHandle()); }

}  // namespace tpaffinity
