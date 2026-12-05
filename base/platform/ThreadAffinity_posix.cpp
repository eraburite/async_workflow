#include "base/ThreadAffinity.h"

#if !defined(_WIN32)

#include <pthread.h>
#include <sched.h>

#include <cstdint>

namespace {

#ifdef CPU_SETSIZE
constexpr int kMaxCpu = CPU_SETSIZE < 64 ? CPU_SETSIZE : 64;
#else
constexpr int kMaxCpu = 64;
#endif

}  // namespace

namespace tpaffinity {

NativeHandle CurrentThreadHandle() {
    return static_cast<NativeHandle>(pthread_self());
}

bool SetAffinity(NativeHandle handle, uint64_t cpuMask) {
    cpu_set_t set;
    CPU_ZERO(&set);
    for (int i = 0; i < kMaxCpu; ++i) {
        if (cpuMask & (uint64_t{1} << i)) {
            CPU_SET(i, &set);
        }
    }
    return ::pthread_setaffinity_np(static_cast<pthread_t>(handle), sizeof(set), &set) == 0;
}

bool SetAffinity(NativeHandle handle, unsigned int cpuId) {
    return SetAffinity(handle, cpuId < 64 ? (uint64_t{1} << cpuId) : uint64_t{0});
}

uint64_t GetAffinity(NativeHandle handle) {
    cpu_set_t set;
    CPU_ZERO(&set);
    if (::pthread_getaffinity_np(static_cast<pthread_t>(handle), sizeof(set), &set) != 0) {
        return 0;
    }
    uint64_t mask = 0;
    for (int i = 0; i < kMaxCpu; ++i) {
        if (CPU_ISSET(i, &set)) {
            mask |= (uint64_t{1} << i);
        }
    }
    return mask;
}

bool SetPriority(NativeHandle handle, int priority) {
    sched_param param{};
    const int policy = priority > 0 ? SCHED_FIFO : SCHED_OTHER;
    param.sched_priority = priority > 0 ? priority : 0;
    return ::pthread_setschedparam(static_cast<pthread_t>(handle), policy, &param) == 0;
}

int GetPriority(NativeHandle handle) {
    sched_param param{};
    int policy = SCHED_OTHER;
    if (::pthread_getschedparam(static_cast<pthread_t>(handle), &policy, &param) != 0) {
        return 0;
    }
    return param.sched_priority;
}

}  // namespace tpaffinity

#endif
