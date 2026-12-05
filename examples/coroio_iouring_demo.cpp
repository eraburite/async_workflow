// coroio_iouring_demo.cpp
// Linux io_uring 后端演示：运行时探测 supported()，不支持时自动回落 ThreadPoolProvider。
// 平台后端头显式 include（coroio/CoroIo.h 门面故意不聚合 platform/，避免硬依赖 liburing.h）。
// 要点：
//   1. IoUringProvider 在未探测到 liburing 时仍是安全空实现，构造/析构都不碰平台头；
//   2. 探测失败切换为 ThreadPoolProvider，协程代码一行不改；
//   3. 协程体是具名自由函数，数据按形参进入帧；ReactorScope 用 run()/stop() 驱动；
//   4. 所有等待带超时兜底，程序在不支持的平台也能正常退出。

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdio>
#include <fstream>
#include <future>
#include <iterator>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "coroio/CoroIo.h"
#include "coroio/platform/IoUringProvider.h"
#include "threadpool/ThreadPool.h"

namespace {

template <class T>
bool waitDone(const coroio::CoroTask<T>& task, std::chrono::milliseconds timeout) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (!task.done() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return task.done();
}

class ReactorScope {
public:
    explicit ReactorScope(coroio::EventLoop& loop) : loop_(&loop) {
        auto exited = std::make_shared<std::promise<void>>();
        exit_ = exited->get_future();
        auto* loopPtr = &loop;
        thread_ = std::thread([loopPtr, exited] {
            loopPtr->run();
            exited->set_value();
        });
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
        while (!loop_->running() && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    }

    ~ReactorScope() {
        loop_->stop();
        if (exit_.wait_for(std::chrono::seconds(3)) != std::future_status::ready) {
            loop_->stop();
        }
        if (thread_.joinable()) {
            thread_.join();
        }
    }

    ReactorScope(const ReactorScope&) = delete;
    ReactorScope& operator=(const ReactorScope&) = delete;

private:
    coroio::EventLoop* loop_;
    std::future<void> exit_;
    std::thread thread_;
};

// 具名协程体：provider 以指针传入，path/data 按值入帧，不捕获外部引用。
coroio::CoroTask<bool> writeOne(coroio::EventLoop& loop,
                                coroio::IAsyncProvider* provider,
                                std::string path,
                                std::string data) {
    const std::size_t expected = data.size();
    const std::size_t written =
        co_await coroio::AsyncWrite(path, std::move(data), provider, &loop);
    co_return written == expected;
}

std::string pathOf(int i) {
    return "coroio_iouring_demo_" + std::to_string(i) + ".tmp";
}

bool readAll(const std::string& path, std::string& out) {
    std::ifstream in(path, std::ios::binary);
    if (!in) {
        return false;
    }
    out.assign(std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>());
    return true;
}

}  // namespace

int main() {
    constexpr int kWrites = 6;

    // 1) 探测：探测对象内部自行完成 ring 初始化/销毁，失败时不抛异常。
    const bool probed = coroio::IoUringProvider::supported();

    coroio::EventLoop& loop = coroio::EventLoop::instance();
    ReactorScope reactor(loop);

    // 2) 回落后端始终就绪；即使 native 可用，也保留它作为演示对照。
    ThreadPoolConfig cfg;
    cfg.MinThreadCount(4).MaxThreadCount(4);
    ThreadPool pool(cfg);
    coroio::ThreadPoolProvider fallback(pool);

    // 3) 按探测结果选择后端；native 对象按需构造，避免无效平台上开 ring。
    std::optional<coroio::IoUringProvider> native;
    coroio::IAsyncProvider* provider = nullptr;
    const char* backend = nullptr;
    if (probed) {
        native.emplace();
    }
    if (native.has_value() && native->nativeAsync()) {
        provider = &(*native);
        backend = "io_uring";
    } else {
        provider = &fallback;
        backend = "ThreadPoolProvider(fallback)";
    }
    // 演示进程级注入点；协程仍显式传 provider，便于对照两种后端。
    coroio::setDefaultProvider(provider);

    std::vector<coroio::CoroTask<bool>> tasks;
    tasks.reserve(kWrites);
    for (int i = 0; i < kWrites; ++i) {
        tasks.push_back(writeOne(loop, provider, pathOf(i),
                                 std::string(64, static_cast<char>('a' + i))));
        tasks.back().startOn(loop);
    }

    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    bool allDone = false;
    while (std::chrono::steady_clock::now() < deadline) {
        allDone = true;
        for (auto& task : tasks) {
            if (!task.done()) {
                allDone = false;
                break;
            }
        }
        if (allDone) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }

    int ok = 0;
    int fail = 0;
    if (allDone) {
        for (auto& task : tasks) {
            try {
                if (task.get()) {
                    ++ok;
                } else {
                    ++fail;
                }
            } catch (...) {
                ++fail;
            }
        }
        for (int i = 0; i < kWrites; ++i) {
            std::string content;
            if (!readAll(pathOf(i), content) ||
                content != std::string(64, static_cast<char>('a' + i))) {
                ++fail;
                --ok;
            }
            std::remove(pathOf(i).c_str());
        }
    } else {
        fail = kWrites;  // 超时兜底：不调用 get() 阻塞
    }

    pool.Flush();
    coroio::setDefaultProvider(nullptr);

    const bool pass = allDone && ok == kWrites && fail == 0;
    std::printf("coroio_iouring_demo: supported=%d backend=%s writes=%d ok=%d fail=%d -> %s\n",
                probed ? 1 : 0, backend, kWrites, ok, fail, pass ? "PASS" : "FAIL");
    return pass ? 0 : 1;
}
