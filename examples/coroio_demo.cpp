// coroio_demo.cpp
// 场景：20 个并发写 + 限流 4（write_frame）。
// 要点：
//   1. 协程体是具名自由函数，path/data 按形参进入协程帧，绝不使用 [&]{...}() 临时闭包；
//   2. EventLoop 用真实 run()/stop() 驱动，startOn(loop) 投递任务，done() 轮询带超时；
//   3. CoroTask<void> 无完成通知，这里统一用 startOn()+done() 后再 get() 收结果；
//   4. 后端注入 ThreadPoolProvider，nativeAsync() 恒为 false。

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdio>
#include <fstream>
#include <future>
#include <iterator>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "coroio/CoroIo.h"
#include "threadpool/ThreadPool.h"

namespace {

// 有界等待：轮询 done()，避免未来在异常路径上无限阻塞。
template <class T>
bool waitDone(const coroio::CoroTask<T>& task, std::chrono::milliseconds timeout) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (!task.done() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return task.done();
}

// 反应堆作用域：真实 API 是 run()/stop()（不是 start()）。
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

// 具名协程体：外部状态全部经形参传入，帧内自持，不依赖临时闭包捕获。
coroio::CoroTask<bool> countedWrite(coroio::EventLoop& loop,
                                    coroio::IAsyncProvider& provider,
                                    coroio::AsyncSemaphore& sem,
                                    std::string path,
                                    std::string data,
                                    std::atomic<int>* inFlight,
                                    std::atomic<int>* peak) {
    const std::size_t expected = data.size();

    // 限流：拿不到配额就挂入信号量等待队列，由 release() 转移许可后唤醒。
    co_await sem.acquire();

    const int current = inFlight->fetch_add(1, std::memory_order_relaxed) + 1;
    int observed = peak->load(std::memory_order_relaxed);
    while (current > observed &&
           !peak->compare_exchange_weak(observed, current, std::memory_order_relaxed)) {
    }

    std::size_t written = 0;
    try {
        written = co_await coroio::AsyncWrite(path, std::move(data), &provider, &loop);
    } catch (...) {
        // 异常路径同样归还配额，避免后续写者永久挂起。
        inFlight->fetch_sub(1, std::memory_order_relaxed);
        sem.release();
        co_return false;
    }
    inFlight->fetch_sub(1, std::memory_order_relaxed);
    sem.release();
    co_return written == expected;
}

std::string pathOf(int i) {
    return "coroio_demo_" + std::to_string(i) + ".tmp";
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
    constexpr int kWrites = 20;
    constexpr int kLimit = 4;

    coroio::EventLoop& loop = coroio::EventLoop::instance();
    ReactorScope reactor(loop);

    ThreadPoolConfig cfg;
    cfg.MinThreadCount(4).MaxThreadCount(4);
    ThreadPool pool(cfg);
    coroio::ThreadPoolProvider provider(pool);
    coroio::AsyncSemaphore sem(kLimit, &loop);

    std::atomic<int> inFlight{0};
    std::atomic<int> peak{0};

    std::vector<coroio::CoroTask<bool>> tasks;
    tasks.reserve(kWrites);
    for (int i = 0; i < kWrites; ++i) {
        tasks.push_back(countedWrite(loop, provider, sem, pathOf(i),
                                     std::string(96, static_cast<char>('A' + (i % 26))),
                                     &inFlight, &peak));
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
            bool good = false;
            try {
                good = task.get();
            } catch (...) {
                good = false;
            }
            if (good) {
                ++ok;
            } else {
                ++fail;
            }
        }
    } else {
        fail = kWrites;  // 超时：未完成的写全部计入失败
    }

    const int observedPeak = peak.load(std::memory_order_relaxed);
    if (allDone) {
        for (int i = 0; i < kWrites; ++i) {
            std::string content;
            const std::string expected(96, static_cast<char>('A' + (i % 26)));
            if (!readAll(pathOf(i), content) || content != expected) {
                ++fail;
                --ok;
            }
            std::remove(pathOf(i).c_str());
        }
    }

    pool.Flush();

    const bool pass = allDone && ok == kWrites && fail == 0 &&
                      observedPeak >= 1 && observedPeak <= kLimit &&
                      inFlight.load(std::memory_order_relaxed) == 0;
    std::printf("coroio_demo: writes=%d limit=%d peak=%d ok=%d fail=%d native=%d -> %s\n",
                kWrites, kLimit, observedPeak, ok, fail,
                provider.nativeAsync() ? 1 : 0, pass ? "PASS" : "FAIL");
    return pass ? 0 : 1;
}
