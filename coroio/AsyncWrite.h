#pragma once

#include <coroutine>
#include <cstddef>
#include <exception>
#include <memory>
#include <string>
#include <thread>
#include <utility>

#include "coroio/AsyncOp.h"
#include "coroio/EventLoop.h"
#include "coroio/IAsyncProvider.h"

namespace coroio {

// 文件写 awaitable：统一走 IAsyncProvider::submitWrite 接缝，
// native 后端与线程池回落对协程层完全透明。
class AsyncWrite {
public:
    AsyncWrite(const std::string& path, std::string data, IAsyncProvider* provider = nullptr,
               EventLoop* loop = nullptr)
        : path_(path),
          data_(std::move(data)),
          provider_(provider),
          loop_(detail::resolveLoop(loop)) {}

    bool await_ready() const noexcept { return false; }

    void await_suspend(std::coroutine_handle<> h) {
        IAsyncProvider* provider = provider_ ? provider_ : &effectiveDefaultProvider();
        op_ = std::make_shared<AsyncOp<std::size_t>>(
            [provider, path = path_, data = std::move(data_)](auto done) mutable {
                std::future<std::size_t> fut = provider->submitWrite(path, std::move(data));
                // future 没有 then：用一个桥接线程等待完成，再把续延交回 EventLoop。
                std::thread([fut = std::move(fut), done = std::move(done)]() mutable {
                    try {
                        std::size_t n = fut.get();
                        done(n, nullptr);
                    } catch (...) {
                        done(std::size_t{0}, std::current_exception());
                    }
                }).detach();
            },
            loop_);
        op_->await_suspend(h);
    }

    std::size_t await_resume() { return op_->await_resume(); }

private:
    std::string path_;
    std::string data_;
    IAsyncProvider* provider_;
    EventLoop* loop_;
    std::shared_ptr<AsyncOp<std::size_t>> op_;
};

}  // namespace coroio
