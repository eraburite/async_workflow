#pragma once

#include <cstddef>
#include <functional>
#include <future>
#include <memory>
#include <string>

#include "coroio/IAsyncProvider.h"

namespace coroio {

// Windows I/O Ring 后端接缝。仅在 CMake 探测到 <ioringapi.h> 时启用检测；
// 运行时通过 GetProcAddress 解析 CreateIoRing，旧系统安全降级，不静态链接。
// 本头不包含任何 Windows 头文件。
class IoRingProvider final : public IAsyncProvider {
public:
    IoRingProvider();
    ~IoRingProvider() override;

    std::future<void> submit(std::function<void()> f) override;
    std::future<std::size_t> submitWrite(const std::string& path, std::string data) override;
    bool nativeAsync() const override;

    // 已走原生 IoRing 写 Submission Queue 的次数（观测用）。
    std::size_t nativeWriteCount() const noexcept;

    static bool supported();

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

}  // namespace coroio
