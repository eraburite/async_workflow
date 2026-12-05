#pragma once

#include <cstddef>
#include <functional>
#include <future>
#include <string>
#include <utility>

#include "coroio/IAsyncProvider.h"
#include "threadpool/ThreadPool.h"

namespace coroio {

// 默认后端：作业派发到 ThreadPool。适用于专用 IO 池（eNormal 公共队列+固定线程）。
class ThreadPoolProvider : public IAsyncProvider {
public:
    explicit ThreadPoolProvider(ThreadPool& pool) : pool_(pool) {}

    std::future<void> submit(std::function<void()> f) override {
        return pool_.SubmitJob(std::move(f));
    }

    std::future<std::size_t> submitWrite(const std::string& path, std::string data) override {
        return pool_.SubmitJob(
            [path = std::string(path), data = std::move(data)]() mutable -> std::size_t {
                return writeFileBlocking(path, data);
            });
    }

    bool nativeAsync() const override { return false; }

    ThreadPool& pool() const noexcept { return pool_; }

private:
    ThreadPool& pool_;
};

}  // namespace coroio
