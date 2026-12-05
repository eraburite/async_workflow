#include "base/ThreadAffinity.h"

#if defined(_WIN32)

#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <windows.h>

namespace tpaffinity {

NativeHandle CurrentThreadHandle() {
    return reinterpret_cast<NativeHandle>(::GetCurrentThread());
}

bool SetAffinity(NativeHandle handle, uint64_t cpuMask) {
    const DWORD_PTR previous = ::SetThreadAffinityMask(reinterpret_cast<HANDLE>(handle),
                                                       static_cast<DWORD_PTR>(cpuMask));
    return previous != 0;
}

bool SetAffinity(NativeHandle handle, unsigned int cpuId) {
    if (cpuId >= 64) {
        return false;
    }
    return SetAffinity(handle, uint64_t{1} << cpuId);
}

uint64_t GetAffinity(NativeHandle handle) {
    DWORD_PTR systemMask = 0;
    DWORD_PTR processMask = 0;
    if (!::GetProcessAffinityMask(::GetCurrentProcess(), &systemMask, &processMask)) {
        return 0;
    }
    // SetThreadAffinityMask 返回旧掩码；立刻恢复，达到"查询"效果。
    const DWORD_PTR previous = ::SetThreadAffinityMask(reinterpret_cast<HANDLE>(handle), processMask);
    if (previous == 0) {
        return processMask;
    }
    ::SetThreadAffinityMask(reinterpret_cast<HANDLE>(handle), previous);
    return static_cast<uint64_t>(previous);
}

bool SetPriority(NativeHandle handle, int priority) {
    return ::SetThreadPriority(reinterpret_cast<HANDLE>(handle), priority) != FALSE;
}

int GetPriority(NativeHandle handle) {
    return ::GetThreadPriority(reinterpret_cast<HANDLE>(handle));
}

}  // namespace tpaffinity

#endif
