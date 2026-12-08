// coroio 后端无关测试：18 例。用例名与目的严格对应 doc/TESTS.md §4。
// 经典 gtest 宏，无 GTEST_SKIP / EXPECT_THAT / gmock / TEST_P，不提供 main()。
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <exception>
#include <fstream>
#include <future>
#include <iterator>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "coroio/CoroIo.h"
#include "tests/async_file_write.hpp"
#include "threadpool/ThreadPool.h"

namespace {

// 有界等待兜底：轮询 done()，避免 get() 在异常路径上无限阻塞。
template <class T>
bool waitDone(const coroio::CoroTask<T>& task, std::chrono::milliseconds timeout) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (!task.done() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return task.done();
}

// 反应堆作用域：先 start(run) 再提交，结束 stop 并 join；退出信号带超时兜底。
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

bool readFileBytes(const std::string& path, std::string& out) {
    std::ifstream in(path, std::ios::binary);
    if (!in) {
        return false;
    }
    out.assign(std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>());
    return true;
}

std::string uniquePath(const std::string& prefix) {
    return prefix + std::to_string(
                        std::chrono::steady_clock::now().time_since_epoch().count()) + ".tmp";
}

// ---- 具名协程体：数据按形参传入，避免临时闭包捕获悬空 ----

coroio::CoroTask<int> value42() {
    co_return 42;
}

coroio::CoroTask<void> voidBody(int* marker) {
    *marker = 1;
    co_return;
}

coroio::CoroTask<int> throwingBody(bool shouldThrow) {
    if (shouldThrow) {
        throw std::runtime_error("coro body boom");
    }
    co_return 7;
}

coroio::CoroTask<int> incrementBody(std::atomic<int>* counter, int result) {
    counter->fetch_add(1, std::memory_order_relaxed);
    co_return result;
}

coroio::CoroTask<int> innerDouble(int v) {
    co_return v * 2;
}

coroio::CoroTask<int> outerPlusOne() {
    const int v = co_await innerDouble(21);
    co_return v + 1;
}

coroio::CoroTask<int> captureResumeThread(ThreadPool* pool, coroio::EventLoop* loop,
                                          std::thread::id* before, std::thread::id* after) {
    *before = std::this_thread::get_id();
    const int value = co_await coroio::AsyncOp<int>(
        [pool](auto done) {
            pool->SubmitJob([done]() mutable { done(5, nullptr); });
        },
        loop);
    *after = std::this_thread::get_id();
    co_return value;
}

coroio::CoroTask<void> semaphoreWaiter(coroio::AsyncSemaphore* sem, int id, std::mutex* mtx,
                                       std::vector<int>* order, std::atomic<int>* doneCount,
                                       std::promise<void>* signal) {
    co_await sem->acquire();
    {
        std::lock_guard<std::mutex> lock(*mtx);
        order->push_back(id);
    }
    if (doneCount->fetch_add(1, std::memory_order_relaxed) + 1 == 2) {
        signal->set_value();
    }
}

coroio::CoroTask<int> offloadAndReturn(ThreadPool* pool, coroio::EventLoop* loop,
                                       std::atomic<int>* ranOnWorker,
                                       std::thread::id* resumedOn) {
    const int value = co_await coroio::AsyncOp<int>(
        [pool, ranOnWorker](auto done) {
            pool->SubmitJob([ranOnWorker, done]() mutable {
                ranOnWorker->fetch_add(1, std::memory_order_relaxed);
                done(7, nullptr);
            });
        },
        loop);
    *resumedOn = std::this_thread::get_id();
    co_return value;
}

coroio::CoroTask<int> offloadThrows(ThreadPool* pool, coroio::EventLoop* loop) {
    const int value = co_await coroio::AsyncOp<int>(
        [pool](auto done) {
            pool->SubmitJob([done]() mutable {
                try {
                    throw std::runtime_error("pool boom");
                } catch (...) {
                    done(0, std::current_exception());
                }
            });
        },
        loop);
    co_return value;
}

coroio::CoroTask<bool> countedWrite(coroio::EventLoop& loop, coroio::IAsyncProvider& provider,
                                    coroio::AsyncSemaphore& sem, std::string filename,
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
        written = co_await coroio::AsyncWrite(filename, std::move(data), &provider, &loop);
    } catch (...) {
        inFlight->fetch_sub(1, std::memory_order_relaxed);
        sem.release();
        throw;
    }
    inFlight->fetch_sub(1, std::memory_order_relaxed);
    sem.release();
    co_return written == expected;
}

coroio::CoroTask<int> smallValue(int v) {
    co_return v;
}

coroio::CoroTask<void> resumeIdWaiter(coroio::AsyncSemaphore* sem, std::thread::id* out,
                                      std::promise<void>* signal) {
    co_await sem->acquire();
    *out = std::this_thread::get_id();
    signal->set_value();
}

}  // namespace

// ---------------- CoroTaskTest ----------------

TEST(CoroTaskTest, ReturnsValue) {
    auto task = value42();
    EXPECT_EQ(task.get(), 42);
    EXPECT_TRUE(task.done());
}

TEST(CoroTaskTest, VoidTask) {
    // void 特化走 return_void，成功路径必须兑现 promise 使 get() 可返回。
    int marker = 0;
    auto task = voidBody(&marker);
    EXPECT_EQ(marker, 0);
    task.start();
    EXPECT_EQ(marker, 1);
    EXPECT_TRUE(task.done());
    EXPECT_NO_THROW(task.get());  // 曾因 return_void 未 set_value 而永久阻塞
}

TEST(CoroTaskTest, PropagatesException) {
    auto task = throwingBody(true);
    EXPECT_THROW(task.get(), std::runtime_error);
    EXPECT_TRUE(task.done());
}

TEST(CoroTaskTest, LazyUntilStart) {
    std::atomic<int> counter{0};
    auto task = incrementBody(&counter, 7);
    EXPECT_EQ(counter.load(std::memory_order_relaxed), 0);
    EXPECT_FALSE(task.done());
    task.start();
    EXPECT_EQ(counter.load(std::memory_order_relaxed), 1);
    EXPECT_EQ(task.get(), 7);
}

TEST(CoroTaskTest, CoAwaitChaining) {
    auto task = outerPlusOne();
    EXPECT_EQ(task.get(), 43);
}

// ---------------- EventLoopTest ----------------

TEST(EventLoopTest, ResumeOnReactorThread) {
    coroio::EventLoop& loop = coroio::EventLoop::instance();
    ReactorScope scope(loop);

    ThreadPoolConfig cfg;
    cfg.MinThreadCount(2).MaxThreadCount(2);
    ThreadPool pool(cfg);

    std::thread::id before;
    std::thread::id after;
    auto task = captureResumeThread(&pool, &loop, &before, &after);
    task.startOn(loop);
    ASSERT_TRUE(waitDone(task, std::chrono::seconds(3)));

    EXPECT_EQ(task.get(), 5);
    EXPECT_EQ(before, loop.threadId());
    EXPECT_EQ(after, loop.threadId());
    pool.Flush();
}

TEST(EventLoopTest, DoubleStartAndStopIdempotent) {
    coroio::EventLoop& loop = coroio::EventLoop::instance();
    ReactorScope scope(loop);
    ASSERT_TRUE(loop.running());
    const std::thread::id originalId = loop.threadId();

    // 第二个 run() 被 started_ 守卫挡回，不应产生第二个反应堆线程。
    auto exited = std::make_shared<std::promise<void>>();
    auto future = exited->get_future();
    std::thread second([&loop, exited] {
        loop.run();
        exited->set_value();
    });
    ASSERT_TRUE(future.wait_for(std::chrono::seconds(2)) == std::future_status::ready);
    second.join();
    EXPECT_EQ(loop.threadId(), originalId);

    loop.stop();
    loop.stop();
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
    while (loop.running() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    EXPECT_FALSE(loop.running());
}

// ---------------- AsyncSemaphoreTest ----------------

TEST(AsyncSemaphoreTest, ImmediateAcquireWhenAvailable) {
    coroio::AsyncSemaphore sem(1);
    auto awaiter = sem.acquire();
    ASSERT_TRUE(awaiter.await_ready());
    awaiter.await_resume();
    EXPECT_EQ(sem.available(), 0);
    sem.release();
    EXPECT_EQ(sem.available(), 1);
}

TEST(AsyncSemaphoreTest, BlocksUntilRelease) {
    coroio::AsyncSemaphore sem(0);  // 无反应堆时 release 就地恢复，便于精确观测 FIFO
    std::mutex mtx;
    std::vector<int> order;
    std::atomic<int> doneCount{0};
    std::promise<void> signal;
    auto signalFuture = signal.get_future();

    auto first = semaphoreWaiter(&sem, 1, &mtx, &order, &doneCount, &signal);
    auto second = semaphoreWaiter(&sem, 2, &mtx, &order, &doneCount, &signal);
    first.start();
    second.start();
    EXPECT_EQ(sem.available(), 0);

    // 第一次 release：只唤醒队首；配额转移给等待者，计数不回滚。
    std::promise<void> firstReleased;
    auto firstFuture = firstReleased.get_future();
    std::thread releaser1([&sem, &firstReleased] {
        sem.release(1);
        firstReleased.set_value();
    });
    ASSERT_TRUE(firstFuture.wait_for(std::chrono::seconds(2)) == std::future_status::ready);
    releaser1.join();
    {
        std::lock_guard<std::mutex> lock(mtx);
        ASSERT_EQ(order.size(), 1u);
        EXPECT_EQ(order[0], 1);
    }
    EXPECT_EQ(sem.available(), 0);

    // 第二次 release：唤醒第二个等待者，顺序仍为 FIFO。
    std::promise<void> secondReleased;
    auto secondFuture = secondReleased.get_future();
    std::thread releaser2([&sem, &secondReleased] {
        sem.release(1);
        secondReleased.set_value();
    });
    ASSERT_TRUE(secondFuture.wait_for(std::chrono::seconds(2)) == std::future_status::ready);
    releaser2.join();
    ASSERT_TRUE(signalFuture.wait_for(std::chrono::seconds(2)) == std::future_status::ready);
    {
        std::lock_guard<std::mutex> lock(mtx);
        ASSERT_EQ(order.size(), 2u);
        EXPECT_EQ(order[0], 1);
        EXPECT_EQ(order[1], 2);
    }
    EXPECT_EQ(sem.available(), 0);
    EXPECT_TRUE(waitDone(first, std::chrono::milliseconds(500)));
    EXPECT_TRUE(waitDone(second, std::chrono::milliseconds(500)));
}

TEST(AsyncSemaphoreTest, CrossThreadResumeFrameLifetime) {
    // 回归 CHANGELOG §1：final_suspend 曾为对称转移，finished 在 await_suspend 内发布，
    // owner 线程看到后 destroy 帧，恢复线程仍在写返回槽 → heap-use-after-free。
    // 修复后 final_suspend=suspend_never，帧由恢复线程在 resume() 尾部释放；
    // owner 不再对已启动帧 destroy。两线程共享信号量各 2 万次压测该窗口。
    constexpr int kIterations = 20000;
    coroio::AsyncSemaphore sem(0);
    std::atomic<int> completed{0};

    // 具名协程体 + 按值捕获指针：避免临时闭包在挂起后悬空。
    auto body = [](coroio::AsyncSemaphore* s, std::atomic<int>* done, int n) -> coroio::CoroTask<void> {
        for (int i = 0; i < n; ++i) {
            co_await s->acquire();
            done->fetch_add(1, std::memory_order_relaxed);
        }
    };

    auto task = body(&sem, &completed, kIterations);
    task.start();

    std::thread releaser([&] {
        for (int i = 0; i < kIterations; ++i) {
            sem.release();
        }
    });

    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (!task.done() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    releaser.join();
    EXPECT_TRUE(task.done());
    EXPECT_EQ(completed.load(), kIterations);
}

// ---------------- AsyncOpTest ----------------

TEST(AsyncOpTest, OffloadsWorkAndResumes) {
    coroio::EventLoop& loop = coroio::EventLoop::instance();
    ReactorScope scope(loop);

    ThreadPoolConfig cfg;
    cfg.MinThreadCount(2).MaxThreadCount(2);
    ThreadPool pool(cfg);

    std::atomic<int> ranOnWorker{0};
    std::thread::id resumedOn;
    auto task = offloadAndReturn(&pool, &loop, &ranOnWorker, &resumedOn);
    task.startOn(loop);
    ASSERT_TRUE(waitDone(task, std::chrono::seconds(3)));

    EXPECT_EQ(task.get(), 7);
    EXPECT_GE(ranOnWorker.load(std::memory_order_relaxed), 1);
    EXPECT_EQ(resumedOn, loop.threadId());
    pool.Flush();
}

TEST(AsyncOpTest, PropagatesWorkException) {
    coroio::EventLoop& loop = coroio::EventLoop::instance();
    ReactorScope scope(loop);

    ThreadPoolConfig cfg;
    cfg.MinThreadCount(2).MaxThreadCount(2);
    ThreadPool pool(cfg);

    auto task = offloadThrows(&pool, &loop);
    task.startOn(loop);
    ASSERT_TRUE(waitDone(task, std::chrono::seconds(3)));

    EXPECT_THROW(task.get(), std::runtime_error);
    pool.Flush();
}

// ---------------- CoroIoIntegrationTest ----------------

TEST(CoroIoIntegrationTest, ConcurrentFileWritesWithFlowControl) {
    coroio::EventLoop& loop = coroio::EventLoop::instance();
    ReactorScope scope(loop);

    ThreadPoolConfig cfg;
    cfg.MinThreadCount(4).MaxThreadCount(4);
    ThreadPool pool(cfg);
    coroio::ThreadPoolProvider provider(pool);
    coroio::AsyncSemaphore sem(3, &loop);  // 12 个写 + 限流 3
    std::atomic<int> inFlight{0};
    std::atomic<int> peak{0};

    const std::string prefix = uniquePath("coroio_flow_");
    std::vector<std::string> paths;
    std::vector<coroio::CoroTask<bool>> tasks;
    paths.reserve(12);
    tasks.reserve(12);

    for (int i = 0; i < 12; ++i) {
        const std::string path = prefix + std::to_string(i);
        const std::string data(64, static_cast<char>('A' + i));
        paths.push_back(path);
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
        ASSERT_TRUE(readFileBytes(paths[i], content));
        EXPECT_EQ(content, std::string(64, static_cast<char>('A' + i)));
        std::remove(paths[i].c_str());
    }
    pool.Flush();
}

TEST(CoroIoIntegrationTest, WriteFileAsyncRoundtrip) {
    coroio::EventLoop& loop = coroio::EventLoop::instance();
    ReactorScope scope(loop);

    ThreadPoolConfig cfg;
    cfg.MinThreadCount(2).MaxThreadCount(2);
    ThreadPool pool(cfg);
    coroio::ThreadPoolProvider provider(pool);
    coroio::AsyncSemaphore sem(1, &loop);

    const std::string path = uniquePath("coroio_roundtrip_");
    std::string data = "hello coroio roundtrip";
    data.push_back('\0');
    data += "binary tail";

    auto task = coroio::testing::writeFileAsync(loop, provider, sem, path, data);
    task.startOn(loop);
    ASSERT_TRUE(waitDone(task, std::chrono::seconds(3)));

    EXPECT_TRUE(task.get());
    EXPECT_EQ(sem.available(), 1);
    std::string content;
    ASSERT_TRUE(readFileBytes(path, content));
    EXPECT_EQ(content, data);
    std::remove(path.c_str());
    pool.Flush();
}

// ---------------- CoroIoApiTest ----------------

TEST(CoroIoApiTest, ThreadPoolProviderSubmitWriteDirect) {
    // 直接走 IAsyncProvider::submitWrite（future 版接口），不经 AsyncWrite awaitable：
    // 成功返回字节数并回读一致；目录不存在经 future 抛异常。
    ThreadPoolConfig cfg;
    cfg.MinThreadCount(1).MaxThreadCount(2);
    ThreadPool pool(cfg);
    coroio::ThreadPoolProvider provider(pool);

    const std::string path = uniquePath("submit_write_direct");
    const std::string payload = "hello submitWrite direct";
    auto wrote = provider.submitWrite(path, payload);
    ASSERT_TRUE(wrote.wait_for(std::chrono::seconds(2)) == std::future_status::ready);
    EXPECT_EQ(wrote.get(), payload.size());

    std::string readBack;
    ASSERT_TRUE(readFileBytes(path, readBack));
    EXPECT_EQ(readBack, payload);
    std::remove(path.c_str());

    // 不存在的目录：异常经 future 传递而非直接抛出。
    auto bad = provider.submitWrite("__no_such_dir__/cannot_write.tmp", "x");
    ASSERT_TRUE(bad.wait_for(std::chrono::seconds(2)) == std::future_status::ready);
    EXPECT_THROW(bad.get(), std::exception);
    pool.Flush();
}

TEST(CoroIoApiTest, ThreadPoolProviderNativeAsync) {
    ThreadPoolConfig cfg;
    cfg.MinThreadCount(1).MaxThreadCount(2);
    ThreadPool pool(cfg);
    coroio::ThreadPoolProvider provider(pool);
    EXPECT_FALSE(provider.nativeAsync());
}

TEST(CoroIoApiTest, EventLoopResumedCount) {
    coroio::EventLoop& loop = coroio::EventLoop::instance();
    ReactorScope scope(loop);
    const std::size_t before = loop.resumedCount();

    auto task = smallValue(11);
    task.startOn(loop);
    ASSERT_TRUE(waitDone(task, std::chrono::seconds(3)));

    EXPECT_EQ(task.get(), 11);
    EXPECT_GT(loop.resumedCount(), before);
}

TEST(CoroIoApiTest, SemaphoreAttachLoop) {
    coroio::EventLoop& loop = coroio::EventLoop::instance();
    ReactorScope scope(loop);

    // 真实 API 没有 attachLoop()；等价做法是在构造时注入 loop 指针。
    coroio::AsyncSemaphore sem(0, &loop);
    std::thread::id resumedOn;
    std::promise<void> signal;
    auto future = signal.get_future();

    auto waiter = resumeIdWaiter(&sem, &resumedOn, &signal);
    waiter.start();  // 测试线程上挂起，等待被释放

    // 用另一个线程 release，避免永久挂起。
    std::thread releaser([&sem] { sem.release(1); });
    ASSERT_TRUE(future.wait_for(std::chrono::seconds(2)) == std::future_status::ready);
    releaser.join();

    EXPECT_EQ(resumedOn, loop.threadId());  // 唤醒统一走反应堆线程
    EXPECT_EQ(sem.available(), 0);          // 配额转移，未回滚
    EXPECT_TRUE(waitDone(waiter, std::chrono::milliseconds(500)));
}
