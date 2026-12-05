#pragma once

#include <cstddef>
#include <functional>
#include <future>
#include <memory>
#include <string>

#include "coroio/IAsyncProvider.h"

namespace coroio {

// Linux io_uring 后端接缝。仅在 CMake 探测到 liburing 时才启用原生实现；
// 否则所有操作安全回落到阻塞实现，nativeAsync() 恒为 false。
// 本头不包含 <liburing.h>，消费方不会引入编译期硬依赖。
class IoUringProvider final : public IAsyncProvider {
public:
    IoUringProvider();
    ~IoUringProvider() override;

    std::future<void> submit(std::function<void()> f) override;
    std::future<std::size_t> submitWrite(const std::string& path, std::string data) override;
    bool nativeAsync() const override;

    static bool supported();

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

}  // namespace coroio
