#pragma once

// header-only 测试组合件：限流 acquire -> AsyncWrite -> release。
//
// 生命周期说明：协程体用具名函数实现，filename/data 按值作为协程形参传入，
// 帧内自持数据；不依赖 `[&]{...}()` 这类临时闭包，避免协程挂起后捕获引用悬空。
// 异常路径同样归还配额，防止后续写者因配额泄漏而永久挂起。

#include <cstddef>
#include <string>
#include <utility>

#include "coroio/AsyncSemaphore.h"
#include "coroio/AsyncWrite.h"
#include "coroio/CoroTask.h"
#include "coroio/EventLoop.h"
#include "coroio/IAsyncProvider.h"

namespace coroio {
namespace testing {

inline CoroTask<bool> writeFileAsync(EventLoop& loop, IAsyncProvider& provider,
                                     AsyncSemaphore& sem, std::string filename,
                                     std::string data) {
    const std::size_t expected = data.size();

    // 限流：拿不到配额就挂进信号量等待队列，由 release() 转移许可后唤醒。
    co_await sem.acquire();

    std::size_t written = 0;
    try {
        // AsyncWrite 把 path/data 按值搬进操作状态；续延由传入的 loop 统一恢复。
        written = co_await AsyncWrite(filename, std::move(data), &provider, &loop);
    } catch (...) {
        sem.release();
        throw;
    }
    sem.release();
    co_return written == expected;
}

}  // namespace testing
}  // namespace coroio
