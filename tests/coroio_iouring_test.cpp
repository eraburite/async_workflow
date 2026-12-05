// io_uring 原生后端测试：5 例，严格对应 doc/TESTS.md §5（第253-263行）。
// 仅在 Linux + liburing 探测成功时由 CMake 构建；运行时探测失败则整组 SKIP。
// 本文件不 include <liburing.h>（provider 头已屏蔽平台依赖），不写 main()。
#include <gtest/gtest.h>

#include <iostream>

// gtest 1.7 没有 GTEST_SKIP：提供等价的兼容实现（仅依赖 iostream）。
#ifndef GTEST_SKIP
#define GTEST_SKIP() do { std::cout << "SKIP: unsupported backend\n"; return; } while (0)
#endif

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstddef>
#include <exception>
#include <fstream>
#include <future>
#include <iterator>
#include <memory>
#include <string>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

#include "coroio/CoroIo.h"
#include "coroio/platform/IoUringProvider.h"
#include "tests/async_file_write.hpp"
#include "threadpool/ThreadPool.h"

namespace {

// 有界等待兜底：轮询 done()，避免异常路径上无限阻塞。
template <class T>
bool waitDone(const coroio::CoroTask<T>& task, std::chrono::milliseconds timeout) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (!task.done() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return task.done();
}

// 反应堆作用域：先 start(run) 再提交，结束 stop 并 join。
class ReactorScope {
public:
    explicit ReactorScope(coroio::EventLoop& loop) : loop_(&loop) {
        auto exited = std::make_shared<std::promise<void>>();
        exitFuture_ = exited->get_future();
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
        if (exitFuture_.wait_for(std::chrono::seconds(3)) != std::future_status::ready) {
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
    std::future<void> exitFuture_;
    std::thread thread_;
};

// 测试临时文件清理：即使断言提前返回也删除落盘文件。
struct TempPaths {
    std::vector<std::string> items;
    ~TempPaths() {
        for (const std::string& p : items) {
            std::remove(p.c_str());
        }
    }
    void add(const std::string& p) { items.push_back(p); }
};

bool readFileBytes(const std::string& path, std::string& out) {
    std::ifstream in(path, std::ios::binary);
    if (!in) {
        return false;
    }
    out.assign(std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>());
    return true;
}

std::string uniquePath(const std::string& prefix) {
    static std::atomic<unsigned long long> seq{0};
    return prefix + std::to_string(
                        std::chrono::steady_clock::now().time_since_epoch().count()) +
           "_" + std::to_string(seq.fetch_add(1, std::memory_order_relaxed)) + ".tmp";
}

// ---- 具名协程体：filename/data 按值传入，避免临时闭包捕获悬空 ----

// 直接 co_await AsyncWrite，走 provider 的 OPENAT -> WRITE -> CLOSE 状态机。
coroio::CoroTask<std::size_t> writeOnce(coroio::EventLoop& loop,
                                        coroio::IAsyncProvider& provider,
                                        std::string path, std::string data) {
    const std::size_t written =
        co_await coroio::AsyncWrite(path, std::move(data), &provider, &loop);
    co_return written;
}

// 12 并发写 + 限流：实测在途峰值，异常路径同样归还配额。
coroio::CoroTask<bool> countedWrite(coroio::EventLoop& loop,
                                    coroio::IAsyncProvider& provider,
                                    coroio::AsyncSemaphore& sem, std::string path,
                                    std::string data, std::atomic<int>* inFlight,
                                    std::atomic<int>* peak) {
    const std::size_t expected = data.size();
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
        inFlight->fetch_sub(1, std::memory_order_relaxed);
        sem.release();
        throw;
    }
    inFlight->fetch_sub(1, std::memory_order_relaxed);
    sem.release();
    co_return written == expected;
}

}  // namespace

// ---------------- CoroIoUringTest ----------------

TEST(CoroIoUringTest, NativeFlagAndAvailability) {
    // 运行时探测：queue_init 失败（如容器禁 io_uring）时整组安全跳过。
    if (!coroio::IoUringProvider::supported()) {
        GTEST_SKIP();
    }

    coroio::IoUringProvider native;
    EXPECT_TRUE(native.nativeAsync());

    ThreadPoolConfig cfg;
    cfg.MinThreadCount(1).MaxThreadCount(2);
    ThreadPool pool(cfg);
    coroio::ThreadPoolProvider fallback(pool);
    EXPECT_FALSE(fallback.nativeAsync());  // 对照组：线程池是代理异步
    pool.Flush();
}

TEST(CoroIoUringTest, NativeFileWriteRoundtrip) {
    if (!coroio::IoUringProvider::supported()) {
        GTEST_SKIP();
    }

    coroio::EventLoop& loop = coroio::EventLoop::instance();
    ReactorScope scope(loop);
    coroio::IoUringProvider provider;
    ASSERT_TRUE(provider.nativeAsync());

    TempPaths paths;
    const std::string path = uniquePath("coroio_uring_roundtrip_");
    paths.add(path);
    std::string data = "hello io_uring roundtrip\n";
    data.push_back('\0');
    data += std::string(32, 'Z');  // 含二进制字节，验证逐字节一致

    auto task = writeOnce(loop, provider, path, data);
    task.startOn(loop);
    ASSERT_TRUE(waitDone(task, std::chrono::seconds(3)));

    EXPECT_EQ(task.get(), data.size());
    std::string content;
    ASSERT_TRUE(readFileBytes(path, content));
    EXPECT_EQ(content, data);
}

TEST(CoroIoUringTest, WriteFailureReportsErrno) {
    if (!coroio::IoUringProvider::supported()) {
        GTEST_SKIP();
    }

    coroio::EventLoop& loop = coroio::EventLoop::instance();
    ReactorScope scope(loop);
    coroio::IoUringProvider provider;
    ASSERT_TRUE(provider.nativeAsync());

    TempPaths paths;
    // 不存在的父目录 -> OPENAT 失败，errno 经 std::system_error 原样回传。
    const std::string path = uniquePath("coroio_uring_missing_dir_") + "/file.bin";
    paths.add(path);

    auto task = writeOnce(loop, provider, path, "should not be written");
    task.startOn(loop);
    ASSERT_TRUE(waitDone(task, std::chrono::seconds(3)));

    bool sawErrno = false;
    try {
        task.get();
        FAIL() << "write into a missing directory should fail";
    } catch (const std::system_error& e) {
        sawErrno = true;
        EXPECT_NE(e.code().value(), 0);
    } catch (const std::exception&) {
        ADD_FAILURE() << "expected std::system_error carrying errno";
    }
    EXPECT_TRUE(sawErrno);
}

TEST(CoroIoUringTest, ConcurrentWritesWithFlowControl) {
    if (!coroio::IoUringProvider::supported()) {
        GTEST_SKIP();
    }

    coroio::EventLoop& loop = coroio::EventLoop::instance();
    ReactorScope scope(loop);
    coroio::IoUringProvider provider;
    ASSERT_TRUE(provider.nativeAsync());

    coroio::AsyncSemaphore sem(3, &loop);  // 12 个写 + 限流 3
    std::atomic<int> inFlight{0};
    std::atomic<int> peak{0};
    TempPaths paths;

    const std::string prefix = uniquePath("coroio_uring_flow_");
    std::vector<std::string> writePaths;
    std::vector<coroio::CoroTask<bool>> tasks;
    writePaths.reserve(12);
    tasks.reserve(12);

    for (int i = 0; i < 12; ++i) {
        const std::string path = prefix + std::to_string(i);
        const std::string data(64, static_cast<char>('A' + i));
        writePaths.push_back(path);
        paths.add(path);
        auto task = countedWrite(loop, provider, sem, path, data, &inFlight, &peak);
        task.startOn(loop);
        tasks.push_back(std::move(task));
    }

    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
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
    ASSERT_TRUE(allDone);

    const int observedPeak = peak.load(std::memory_order_relaxed);
    EXPECT_LE(observedPeak, 3);
    EXPECT_GE(observedPeak, 1);
    EXPECT_EQ(inFlight.load(std::memory_order_relaxed), 0);

    for (int i = 0; i < 12; ++i) {
        EXPECT_TRUE(tasks[i].get());
        std::string content;
        ASSERT_TRUE(readFileBytes(writePaths[i], content));
        EXPECT_EQ(content, std::string(64, static_cast<char>('A' + i)));
    }
}

TEST(CoroIoUringTest, ParityWithFallbackProvider) {
    if (!coroio::IoUringProvider::supported()) {
        GTEST_SKIP();
    }

    coroio::EventLoop& loop = coroio::EventLoop::instance();
    ReactorScope scope(loop);

    ThreadPoolConfig cfg;
    cfg.MinThreadCount(2).MaxThreadCount(2);
    ThreadPool pool(cfg);
    coroio::ThreadPoolProvider fallback(pool);
    coroio::IoUringProvider native;
    ASSERT_TRUE(native.nativeAsync());
    ASSERT_FALSE(fallback.nativeAsync());

    coroio::AsyncSemaphore fallbackSem(1, &loop);
    coroio::AsyncSemaphore nativeSem(1, &loop);
    TempPaths paths;
    const std::string prefix = uniquePath("coroio_uring_parity_");
    const std::string fallbackPath = prefix + "_fallback";
    const std::string nativePath = prefix + "_native";
    paths.add(fallbackPath);
    paths.add(nativePath);

    std::string data = "parity payload\n";
    data.push_back('\0');
    data += std::string(17, 'Q');

    // 同一份协程代码（writeFileAsync）分别用两个后端执行。
    auto fallbackTask = coroio::testing::writeFileAsync(loop, fallback, fallbackSem,
                                                        fallbackPath, data);
    auto nativeTask = coroio::testing::writeFileAsync(loop, native, nativeSem,
                                                      nativePath, data);
    fallbackTask.startOn(loop);
    nativeTask.startOn(loop);
    ASSERT_TRUE(waitDone(fallbackTask, std::chrono::seconds(3)));
    ASSERT_TRUE(waitDone(nativeTask, std::chrono::seconds(3)));

    EXPECT_TRUE(fallbackTask.get());
    EXPECT_TRUE(nativeTask.get());
    EXPECT_EQ(fallbackSem.available(), 1);
    EXPECT_EQ(nativeSem.available(), 1);

    std::string fallbackBytes;
    std::string nativeBytes;
    ASSERT_TRUE(readFileBytes(fallbackPath, fallbackBytes));
    ASSERT_TRUE(readFileBytes(nativePath, nativeBytes));
    EXPECT_EQ(fallbackBytes, data);
    EXPECT_EQ(nativeBytes, data);
    EXPECT_EQ(nativeBytes, fallbackBytes);  // 逐字节一致
    pool.Flush();
}
