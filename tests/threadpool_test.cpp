// threadpool 模块 gtest 用例（doc/TESTS.md §2，30 例）。
// 仅使用经典 gtest 宏，兼容 gtest 1.7。

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <functional>
#include <future>
#include <memory>
#include <set>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "base/Log.h"
#include "threadpool/ThreadPool.h"
#include "threadpool/ThreadPoolConfig.h"
#include "threadpool/WorkerSnapshot.h"
#include "threadpool/detail/MyTask.h"
#include "threadpool/strategies/DefaultSchedulingStrategy.h"
#include "threadpool/strategies/HashStripingStrategy.h"
#include "threadpool/strategies/LeastLoadStrategy.h"
#include "threadpool/strategies/LifoSchedulingStrategy.h"
#include "threadpool/strategies/PrioritySchedulingStrategy.h"
#include "threadpool/strategies/RingBufferSchedulingStrategy.h"
#include "threadpool/strategies/RoundRobinStrategy.h"

namespace {

using Clock = std::chrono::steady_clock;

bool WaitUntil(const std::function<bool()>& predicate, std::chrono::milliseconds timeout) {
    const auto deadline = Clock::now() + timeout;
    while (Clock::now() < deadline) {
        if (predicate()) return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return predicate();
}

// 占住唯一 worker：先置 started，再保持忙碌一段时间，给公共/私有队列制造积压。
std::future<void> SubmitOccupyingTask(ThreadPool& pool, std::atomic<bool>& started,
                                      std::chrono::milliseconds hold) {
    return pool.SubmitJob([&started, hold] {
        started.store(true, std::memory_order_release);
        std::this_thread::sleep_for(hold);
    });
}

std::vector<std::future<void>> SubmitIncrementTasks(ThreadPool& pool, int count,
                                                    std::atomic<int>& counter) {
    std::vector<std::future<void>> futures;
    futures.reserve(static_cast<std::size_t>(count));
    for (int i = 0; i < count; ++i) {
        futures.push_back(pool.SubmitJob([&counter] {
            counter.fetch_add(1, std::memory_order_relaxed);
        }));
    }
    return futures;
}

template <class T>
void ExpectCancelled(std::future<T>& future) {
    EXPECT_EQ(std::future_status::ready, future.wait_for(std::chrono::seconds(2)));
    EXPECT_THROW(future.get(), TaskCancelledException);
}

tpdetail::MyTask::Ptr MakeTask(int priority = 0) {
    return std::make_shared<tpdetail::MyTask>([] {}, nullptr, priority);
}

ThreadPoolConfig FixedPoolConfig(std::size_t threads) {
    ThreadPoolConfig cfg;
    cfg.MinThreadCount(threads).MaxThreadCount(threads).EnableMonitor(false);
    return cfg;
}

}  // namespace

// ---------------------------------------------------------------------------
// ThreadPoolConfigTest
// ---------------------------------------------------------------------------

TEST(ThreadPoolConfigTest, SetThreadBoundsValidates) {
    ThreadPoolConfig cfg;
    cfg.MaxThreadCount(1);
    cfg.MinThreadCount(9);
    EXPECT_EQ(9u, cfg.MinThreadCount());
    EXPECT_EQ(9u, cfg.MaxThreadCount());  // Min 抬升 Max

    cfg.MaxThreadCount(2);
    EXPECT_EQ(2u, cfg.MaxThreadCount());
    EXPECT_EQ(2u, cfg.MinThreadCount());  // Max 压回 Min

    cfg.MinThreadCount(0);
    EXPECT_EQ(1u, cfg.MinThreadCount());  // 下限被夹到 1
    EXPECT_EQ(2u, cfg.MaxThreadCount());

    cfg.QueueSize(0);
    EXPECT_EQ(1u, cfg.QueueSize());
    cfg.CheckScalingTimeInterval(std::chrono::milliseconds(0));
    EXPECT_EQ(std::chrono::milliseconds(1), cfg.CheckScalingTimeInterval());
    cfg.WaitTimeout(std::chrono::milliseconds(-5));
    EXPECT_EQ(std::chrono::milliseconds(1), cfg.WaitTimeout());
    cfg.VariableThreadLifetime(0);
    EXPECT_EQ(1, cfg.VariableThreadLifetime());
}

TEST(ThreadPoolConfigTest, BuiltinPresets) {
    const unsigned int hw =
        std::thread::hardware_concurrency() == 0 ? 1u : std::thread::hardware_concurrency();

    const ThreadPoolConfig def = ThreadPoolConfig::Default();
    EXPECT_EQ(1u, def.MinThreadCount());
    EXPECT_EQ(hw, def.MaxThreadCount());
    EXPECT_FALSE(def.EnableMonitor());

    const ThreadPoolConfig cpu = ThreadPoolConfig::CpuBound();
    EXPECT_EQ(hw, cpu.MinThreadCount());
    EXPECT_EQ(hw, cpu.MaxThreadCount());
    EXPECT_FALSE(cpu.EnableMonitor());

    const ThreadPoolConfig io = ThreadPoolConfig::IoBound();
    EXPECT_EQ(hw, io.MinThreadCount());
    EXPECT_EQ(hw * 2u, io.MaxThreadCount());
    EXPECT_TRUE(io.EnableMonitor());

    const ThreadPoolConfig single = ThreadPoolConfig::SingleThreaded();
    EXPECT_EQ(1u, single.MinThreadCount());
    EXPECT_EQ(1u, single.MaxThreadCount());
    EXPECT_FALSE(single.EnableMonitor());

    const ThreadPoolConfig high = ThreadPoolConfig::HighThroughput();
    EXPECT_EQ(hw, high.MinThreadCount());
    EXPECT_EQ(hw * 2u, high.MaxThreadCount());
    EXPECT_TRUE(high.EnableMonitor());

    const ThreadPoolConfig low = ThreadPoolConfig::LowLatency();
    EXPECT_EQ(1u, low.MinThreadCount());
    EXPECT_EQ(hw, low.MaxThreadCount());
    EXPECT_TRUE(low.EnableMonitor());
}

TEST(ThreadPoolConfigTest, CpuBoundPresetMonitorsOff) {
    const ThreadPoolConfig cfg = ThreadPoolConfig::CpuBound();
    EXPECT_FALSE(cfg.EnableMonitor());
    EXPECT_EQ(cfg.MinThreadCount(), cfg.MaxThreadCount());
    EXPECT_TRUE(cfg.DispatchStrategy() != nullptr);  // 固定线程数场景下选 LeastLoad
}

TEST(ThreadPoolConfigTest, IoBoundPresetMonitorsOnAndScales) {
    const ThreadPoolConfig cfg = ThreadPoolConfig::IoBound();
    EXPECT_TRUE(cfg.EnableMonitor());
    EXPECT_GT(cfg.MaxThreadCount(), cfg.MinThreadCount());
}

TEST(ThreadPoolConfigTest, SingleThreadedPreset) {
    const ThreadPoolConfig cfg = ThreadPoolConfig::SingleThreaded();
    EXPECT_EQ(1u, cfg.MinThreadCount());
    EXPECT_EQ(1u, cfg.MaxThreadCount());
    EXPECT_FALSE(cfg.EnableMonitor());
}

// ---------------------------------------------------------------------------
// ThreadPoolTest
// ---------------------------------------------------------------------------

TEST(ThreadPoolTest, SubmitReturnsValue) {
    ThreadPool pool(FixedPoolConfig(2));
    std::future<int> future = pool.SubmitJob([] { return 42; });
    ASSERT_EQ(std::future_status::ready, future.wait_for(std::chrono::seconds(2)));
    EXPECT_EQ(42, future.get());
}

TEST(ThreadPoolTest, SubmitVoidTask) {
    ThreadPool pool(FixedPoolConfig(2));
    std::atomic<int> counter{0};
    std::future<void> future = pool.SubmitJob([&counter] {
        counter.fetch_add(1, std::memory_order_relaxed);
    });
    ASSERT_EQ(std::future_status::ready, future.wait_for(std::chrono::seconds(2)));
    EXPECT_NO_THROW(future.get());
    EXPECT_EQ(1, counter.load());
}

TEST(ThreadPoolTest, SubmitWithArgs) {
    ThreadPool pool(FixedPoolConfig(2));
    // 带路由键/优先级/超时的变参转发重载（const char* 键）。
    std::future<int> a = pool.SubmitJob("key", 3, std::chrono::milliseconds(0),
                                        [](int x, int y) { return x + y; }, 20, 22);
    ASSERT_EQ(std::future_status::ready, a.wait_for(std::chrono::seconds(2)));
    EXPECT_EQ(42, a.get());

    // std::string 键重载，转发一个移动语义参数。
    std::string text = "abc";
    std::future<std::size_t> b = pool.SubmitJob(std::string("key"), 1,
                                                std::chrono::milliseconds(0),
                                                [](std::string s) { return s.size(); },
                                                std::move(text));
    ASSERT_EQ(std::future_status::ready, b.wait_for(std::chrono::seconds(2)));
    EXPECT_EQ(3u, b.get());
}

TEST(ThreadPoolTest, PropagatesException) {
    ThreadPool pool(FixedPoolConfig(2));
    std::future<int> future = pool.SubmitJob([]() -> int {
        throw std::runtime_error("boom");
    });
    ASSERT_EQ(std::future_status::ready, future.wait_for(std::chrono::seconds(2)));
    try {
        future.get();
        ADD_FAILURE() << "future 应当重抛任务异常";
    } catch (const std::runtime_error& error) {
        EXPECT_STREQ("boom", error.what());
    }

    // 异常任务不应打坏池：后续任务仍能正常完成。
    std::future<int> next = pool.SubmitJob([] { return 7; });
    ASSERT_EQ(std::future_status::ready, next.wait_for(std::chrono::seconds(2)));
    EXPECT_EQ(7, next.get());
}

TEST(ThreadPoolTest, StressManyTasks) {
    const int count = 500;
    ThreadPool pool(FixedPoolConfig(4));
    std::vector<int> hits(static_cast<std::size_t>(count), 0);
    std::vector<std::future<void>> futures;
    futures.reserve(static_cast<std::size_t>(count));
    for (int i = 0; i < count; ++i) {
        futures.push_back(pool.SubmitJob([&hits, i] { ++hits[static_cast<std::size_t>(i)]; }));
    }
    for (auto& future : futures) {
        ASSERT_EQ(std::future_status::ready, future.wait_for(std::chrono::seconds(5)));
        EXPECT_NO_THROW(future.get());
    }
    for (int i = 0; i < count; ++i) {
        EXPECT_EQ(1, hits[static_cast<std::size_t>(i)]);
    }
    // 统计在 Execute()（置 future）之后由 OnTaskFinished 累加，future 就绪
    // 不保证最后一笔已落账；轮询到落账再断言（CHANGELOG §4）。
    EXPECT_TRUE(WaitUntil([&pool, count] {
        return pool.GetStatistics().completed == static_cast<std::size_t>(count);
    }, std::chrono::seconds(2)));
    EXPECT_EQ(static_cast<std::size_t>(count), pool.GetStatistics().completed);
}

TEST(ThreadPoolTest, CancelCurrentTaskSurfacesException) {
    ThreadPool pool(FixedPoolConfig(2));
    std::future<bool> future = pool.SubmitJob([] { return ThreadPool::CancelCurrentTask(); });
    ASSERT_EQ(std::future_status::ready, future.wait_for(std::chrono::seconds(2)));
    EXPECT_THROW(future.get(), TaskCancelledException);
}

TEST(ThreadPoolTest, GracefulShutdownDrainsQueuedTasks) {
    ThreadPool pool(FixedPoolConfig(1));
    std::atomic<int> counter{0};
    std::vector<std::future<void>> futures = SubmitIncrementTasks(pool, 30, counter);

    pool.Shutdown(ThreadPoolShutdownMode::eGraceful);

    EXPECT_EQ(30, counter.load());
    for (auto& future : futures) {
        EXPECT_EQ(std::future_status::ready, future.wait_for(std::chrono::milliseconds(0)));
        EXPECT_NO_THROW(future.get());
    }
}

TEST(ThreadPoolTest, ImmediateShutdownDiscardsQueuedTasks) {
    ThreadPool pool(FixedPoolConfig(1));
    std::atomic<bool> started{false};
    std::atomic<int> ran{0};
    std::future<void> head = pool.SubmitJob([&started, &ran] {
        started.store(true, std::memory_order_release);
        std::this_thread::sleep_for(std::chrono::milliseconds(300));
        ran.fetch_add(1, std::memory_order_relaxed);
    });
    ASSERT_TRUE(WaitUntil([&started] { return started.load(std::memory_order_acquire); },
                          std::chrono::seconds(2)));

    std::atomic<int> queuedRan{0};
    std::vector<std::future<void>> futures = SubmitIncrementTasks(pool, 20, queuedRan);

    pool.Shutdown(ThreadPoolShutdownMode::eImmediate);

    EXPECT_EQ(std::future_status::ready, head.wait_for(std::chrono::seconds(2)));
    EXPECT_NO_THROW(head.get());
    EXPECT_EQ(1, ran.load());
    EXPECT_EQ(0, queuedRan.load());
    for (auto& future : futures) ExpectCancelled(future);
}

TEST(ThreadPoolTest, RejectSubmitAfterShutdown) {
    ThreadPool pool(FixedPoolConfig(1));
    pool.Shutdown(ThreadPoolShutdownMode::eImmediate);
    EXPECT_THROW(pool.SubmitJob([] { return 1; }), std::runtime_error);
}

TEST(ThreadPoolTest, FlushDiscardsQueuedTasks) {
    ThreadPool pool(FixedPoolConfig(1));
    std::atomic<bool> started{false};
    std::atomic<int> ran{0};
    std::future<void> head = pool.SubmitJob([&started, &ran] {
        started.store(true, std::memory_order_release);
        std::this_thread::sleep_for(std::chrono::milliseconds(300));
        ran.fetch_add(1, std::memory_order_relaxed);
    });
    ASSERT_TRUE(WaitUntil([&started] { return started.load(std::memory_order_acquire); },
                          std::chrono::seconds(2)));

    std::atomic<int> queuedRan{0};
    std::vector<std::future<void>> futures = SubmitIncrementTasks(pool, 20, queuedRan);

    pool.Flush();

    EXPECT_EQ(std::future_status::ready, head.wait_for(std::chrono::seconds(2)));
    EXPECT_NO_THROW(head.get());
    EXPECT_EQ(0, queuedRan.load());
    for (auto& future : futures) ExpectCancelled(future);
}

TEST(ThreadPoolTest, FlushStatsRecorded) {
    ThreadPool pool(FixedPoolConfig(1));
    std::atomic<bool> started{false};
    std::future<void> head = SubmitOccupyingTask(pool, started, std::chrono::milliseconds(100));
    ASSERT_TRUE(WaitUntil([&started] { return started.load(std::memory_order_acquire); },
                          std::chrono::seconds(2)));

    std::atomic<int> queuedRan{0};
    std::vector<std::future<void>> futures = SubmitIncrementTasks(pool, 20, queuedRan);
    pool.Flush();

    ASSERT_EQ(std::future_status::ready, head.wait_for(std::chrono::seconds(2)));
    EXPECT_NO_THROW(head.get());

    const ThreadPoolStatistics stats = pool.GetStatistics();
    EXPECT_EQ(21u, stats.totalSubmitted);  // Flush 不改变已提交口径
    EXPECT_EQ(20u, stats.totalCancelled);
    EXPECT_LE(stats.totalCompleted, 1u);
    for (auto& future : futures) ExpectCancelled(future);
}

TEST(ThreadPoolTest, StopAcceptingWaitsRunningDiscardsQueue) {
    ThreadPool pool(FixedPoolConfig(1));
    std::atomic<bool> started{false};
    std::atomic<int> ran{0};
    std::future<void> head = pool.SubmitJob([&started, &ran] {
        started.store(true, std::memory_order_release);
        std::this_thread::sleep_for(std::chrono::milliseconds(300));
        ran.fetch_add(1, std::memory_order_relaxed);
    });
    ASSERT_TRUE(WaitUntil([&started] { return started.load(std::memory_order_acquire); },
                          std::chrono::seconds(2)));

    std::atomic<int> queuedRan{0};
    std::vector<std::future<void>> futures = SubmitIncrementTasks(pool, 20, queuedRan);

    pool.Shutdown(ThreadPoolShutdownMode::eStopAccepting);

    // 运行中的任务被等完，排队任务被丢弃。
    EXPECT_EQ(1, ran.load());
    EXPECT_EQ(0, queuedRan.load());
    EXPECT_EQ(std::future_status::ready, head.wait_for(std::chrono::milliseconds(0)));
    EXPECT_NO_THROW(head.get());
    for (auto& future : futures) ExpectCancelled(future);
}

TEST(ThreadPoolTest, ForeachThreadVisitsAllStable) {
    ThreadPool pool(FixedPoolConfig(3));
    std::vector<std::size_t> indices;
    std::set<tpaffinity::NativeHandle> handles;
    pool.ForeachThread([&indices, &handles](std::size_t index, tpaffinity::NativeHandle handle) {
        indices.push_back(index);
        handles.insert(handle);
    });

    ASSERT_EQ(3u, indices.size());
    EXPECT_EQ(0u, indices[0]);
    EXPECT_EQ(1u, indices[1]);
    EXPECT_EQ(2u, indices[2]);
    EXPECT_EQ(3u, handles.size());  // 每个固定线程各回调一次，句柄互不相同
}

TEST(ThreadPoolTest, CpuBoundPresetRuns) {
    ThreadPool pool(ThreadPoolConfig::CpuBound());
    std::future<int> future = pool.SubmitJob([] { return 99; });
    ASSERT_EQ(std::future_status::ready, future.wait_for(std::chrono::seconds(2)));
    EXPECT_EQ(99, future.get());
}

// ---------------------------------------------------------------------------
// DispatchStrategyTest
// ---------------------------------------------------------------------------

TEST(DispatchStrategyTest, RoundRobinCycles) {
    ThreadPoolContext ctx;
    RoundRobinStrategy strategy({0, 1, 2});
    const int expected[] = {0, 1, 2, 0, 1, 2};
    for (int i = 0; i < 6; ++i) {
        // 同一个 routingKey 不粘线程：按 0→1→2 循环。
        EXPECT_EQ(expected[i], strategy.GetTargetIndex("same-key", ctx));
    }

    strategy.UpdateCandidates({7, 8});
    EXPECT_EQ(7, strategy.GetTargetIndex("any", ctx));
    EXPECT_EQ(8, strategy.GetTargetIndex("any", ctx));

    RoundRobinStrategy empty;
    EXPECT_EQ(-1, empty.GetTargetIndex("any", ctx));
}

TEST(DispatchStrategyTest, HashStripingIsDeterministic) {
    ThreadPoolContext ctx;
    HashStripingStrategy strategy({0, 1, 2, 3});
    const int first = strategy.GetTargetIndex("order-42", ctx);
    const int second = strategy.GetTargetIndex("order-42", ctx);
    EXPECT_EQ(first, second);
    EXPECT_GE(first, 0);
    EXPECT_LT(first, 4);

    // 同一批候选集内切换路由键仍然落在合法区间。
    const int other = strategy.GetTargetIndex("order-43", ctx);
    EXPECT_GE(other, 0);
    EXPECT_LT(other, 4);

    HashStripingStrategy empty;
    EXPECT_EQ(-1, empty.GetTargetIndex("any", ctx));
}

TEST(DispatchStrategyTest, LeastLoadPicksMinPending) {
    ThreadPoolContext ctx;
    const std::vector<int> candidates{0, 1, 2};
    LeastLoadStrategy strategy(candidates);
    strategy.SetPendingCount(0, 5);
    strategy.SetPendingCount(1, 2);
    strategy.SetPendingCount(2, 9);
    EXPECT_EQ(1, strategy.GetTargetIndex("any", ctx));

    // 构造期直接吃入负载快照的重载。
    const std::vector<std::size_t> loads{3, 1, 2};
    LeastLoadStrategy snapshot(loads);
    EXPECT_EQ(1, snapshot.GetTargetIndex("any", ctx));

    strategy.SetPendingCount(1, 20);
    EXPECT_EQ(0, strategy.GetTargetIndex("any", ctx));
}

// ---------------------------------------------------------------------------
// SchedulingStrategyTest
// ---------------------------------------------------------------------------

TEST(SchedulingStrategyTest, FifoOrder) {
    DefaultSchedulingStrategy queue;
    const tpdetail::MyTask::Ptr a = MakeTask();
    const tpdetail::MyTask::Ptr b = MakeTask();
    const tpdetail::MyTask::Ptr c = MakeTask();
    queue.Push(a);
    queue.Push(b);
    queue.Push(c);
    EXPECT_EQ(3u, queue.Size());

    tpdetail::MyTask::Ptr out;
    ASSERT_TRUE(queue.Pop(out, 0));
    EXPECT_EQ(a, out);
    ASSERT_TRUE(queue.Pop(out, 0));
    EXPECT_EQ(b, out);
    ASSERT_TRUE(queue.Pop(out, 0));
    EXPECT_EQ(c, out);
    EXPECT_FALSE(queue.Pop(out, 0));
    EXPECT_TRUE(queue.Empty());
}

TEST(SchedulingStrategyTest, LifoOrder) {
    LifoSchedulingStrategy queue;
    const tpdetail::MyTask::Ptr a = MakeTask();
    const tpdetail::MyTask::Ptr b = MakeTask();
    const tpdetail::MyTask::Ptr c = MakeTask();
    queue.Push(a);
    queue.Push(b);
    queue.Push(c);

    tpdetail::MyTask::Ptr out;
    ASSERT_TRUE(queue.Pop(out, 0));
    EXPECT_EQ(c, out);  // 队尾优先
    ASSERT_TRUE(queue.Pop(out, 0));
    EXPECT_EQ(b, out);
    ASSERT_TRUE(queue.Pop(out, 0));
    EXPECT_EQ(a, out);
    EXPECT_FALSE(queue.Pop(out, 0));
}

TEST(SchedulingStrategyTest, PriorityOrder) {
    PrioritySchedulingStrategy queue;
    const tpdetail::MyTask::Ptr low = MakeTask(9);
    const tpdetail::MyTask::Ptr mid = MakeTask(5);
    const tpdetail::MyTask::Ptr high = MakeTask(1);
    queue.Push(low);
    queue.Push(mid);
    queue.Push(high);

    tpdetail::MyTask::Ptr out;
    ASSERT_TRUE(queue.Pop(out, 0));
    EXPECT_EQ(high, out);  // 数值小的优先级高
    ASSERT_TRUE(queue.Pop(out, 0));
    EXPECT_EQ(mid, out);
    ASSERT_TRUE(queue.Pop(out, 0));
    EXPECT_EQ(low, out);
    EXPECT_FALSE(queue.Pop(out, 0));
}

TEST(SchedulingStrategyTest, RingBufferOverwritesOldest) {
    RingBufferSchedulingStrategy queue(2);
    const tpdetail::MyTask::Ptr oldest = MakeTask();
    const tpdetail::MyTask::Ptr middle = MakeTask();
    const tpdetail::MyTask::Ptr newest = MakeTask();

    queue.Push(oldest);
    queue.Push(middle);
    queue.Push(newest);  // 容量满，覆盖最旧的 oldest

    // 源码的 push_or_replace 只覆盖元素，不触发 discard handler；
    // 因此这里断言调度器"丢最旧、保最新"的出队顺序，而非被覆盖 future 的取消通知。
    EXPECT_EQ(2u, queue.Size());

    tpdetail::MyTask::Ptr out;
    ASSERT_TRUE(queue.Pop(out, 0));
    EXPECT_EQ(middle, out);
    ASSERT_TRUE(queue.Pop(out, 0));
    EXPECT_EQ(newest, out);
    EXPECT_FALSE(queue.Pop(out, 0));
}

// ---------------------------------------------------------------------------
// StatisticsTest
// ---------------------------------------------------------------------------

TEST(StatisticsTest, CountsSubmittedCompletedFailed) {
    ThreadPool pool(FixedPoolConfig(2));
    const int total = 100;
    const int successful = 75;
    std::vector<std::future<int>> futures;
    futures.reserve(static_cast<std::size_t>(total));
    for (int i = 0; i < total; ++i) {
        futures.push_back(pool.SubmitJob([i, successful]() -> int {
            if (i >= successful) throw std::runtime_error("boom");
            return i;
        }));
    }
    for (int i = 0; i < total; ++i) {
        ASSERT_EQ(std::future_status::ready, futures[i].wait_for(std::chrono::seconds(3)));
        if (i < successful) {
            EXPECT_NO_THROW(futures[i].get());
        } else {
            EXPECT_THROW(futures[i].get(), std::runtime_error);
        }
    }

    // future 就绪后最后一笔统计可能尚未落账，轮询到 completed+failed 达标。
    EXPECT_TRUE(WaitUntil([&pool, total] {
        const ThreadPoolStatistics s = pool.GetStatistics();
        return s.completed + s.failed == static_cast<std::size_t>(total);
    }, std::chrono::seconds(2)));
    const ThreadPoolStatistics stats = pool.GetStatistics();
    EXPECT_EQ(static_cast<std::size_t>(total), stats.totalSubmitted);
    EXPECT_EQ(static_cast<std::size_t>(successful), stats.totalCompleted);
    EXPECT_EQ(static_cast<std::size_t>(total - successful), stats.totalFailed);
    EXPECT_EQ(0u, stats.totalCancelled);
}

TEST(StatisticsTest, CountsCancelledTask) {
    ThreadPool pool(FixedPoolConfig(1));
    std::future<bool> future = pool.SubmitJob([] { return ThreadPool::CancelCurrentTask(); });
    ASSERT_EQ(std::future_status::ready, future.wait_for(std::chrono::seconds(2)));
    EXPECT_THROW(future.get(), TaskCancelledException);

    EXPECT_TRUE(WaitUntil([&pool] { return pool.GetStatistics().cancelled == 1u; },
                          std::chrono::seconds(2)));
    const ThreadPoolStatistics stats = pool.GetStatistics();
    EXPECT_EQ(1u, stats.cancelled);
    EXPECT_EQ(0u, stats.completed);
    EXPECT_EQ(1u, stats.submitted);
}

TEST(StatisticsTest, TracksExecutionAndWaitTime) {
    ThreadPool pool(FixedPoolConfig(1));
    std::future<void> head = pool.SubmitJob([] {
        std::this_thread::sleep_for(std::chrono::milliseconds(30));
    });
    std::future<int> tail = pool.SubmitJob([] { return 1; });
    ASSERT_EQ(std::future_status::ready, tail.wait_for(std::chrono::seconds(2)));
    EXPECT_EQ(1, tail.get());
    ASSERT_EQ(std::future_status::ready, head.wait_for(std::chrono::seconds(2)));
    EXPECT_NO_THROW(head.get());

    EXPECT_TRUE(WaitUntil([&pool] { return pool.GetStatistics().completed == 2u; },
                          std::chrono::seconds(2)));
    const ThreadPoolStatistics stats = pool.GetStatistics();
    EXPECT_EQ(2u, stats.completed);
    EXPECT_GT(stats.total_exec_us, 0u);
    EXPECT_GT(stats.total_wait_us, 0u);
    EXPECT_GT(stats.max_exec_us, 0u);
    EXPECT_GT(stats.max_wait_us, 0u);
    EXPECT_GT(stats.avg_exec_us(), 0.0);
    EXPECT_GT(stats.avg_wait_us(), 0.0);
}

TEST(StatisticsTest, StatisticsCallbackInvoked) {
    ThreadPoolConfig cfg;
    cfg.MinThreadCount(1).MaxThreadCount(1).EnableMonitor(true)
        .CheckScalingTimeInterval(std::chrono::milliseconds(10));
    ThreadPool pool(cfg);
    std::atomic<int> calls{0};
    // 源码中 config 持有的 callback 未被 Impl 读取，须经门面设置。
    pool.SetStatisticsCallback([&calls](const ThreadPoolStatistics& stats) {
        (void)stats;
        calls.fetch_add(1, std::memory_order_relaxed);
    });

    std::future<int> future = pool.SubmitJob([] { return 5; });
    ASSERT_EQ(std::future_status::ready, future.wait_for(std::chrono::seconds(2)));
    EXPECT_EQ(5, future.get());

    EXPECT_TRUE(WaitUntil([&calls] { return calls.load(std::memory_order_relaxed) > 0; },
                          std::chrono::seconds(3)));
    EXPECT_GT(calls.load(std::memory_order_relaxed), 0);
}

// ---------------------------------------------------------------------------
// 动态伸缩 / 维测（CHANGELOG §2.2 / §5）
// ---------------------------------------------------------------------------

TEST(ThreadPoolTest, DynamicThreadsExpandAndReclaim) {
    // 回归 CHANGELOG §2.2：缩容后 VariableThread 退出置 eStopped，
    // CanBeShutdown 必须纳入 IsDead()，否则线程数虚高、阻止后续缩容。
    ThreadPoolConfig cfg;
    cfg.MinThreadCount(1).MaxThreadCount(4).EnableMonitor(true)
        .CheckScalingTimeInterval(std::chrono::milliseconds(5))
        .VariableThreadLifetime(2);
    ThreadPool pool(cfg);

    // 占住唯一 worker 并制造积压，触发扩容。
    std::atomic<bool> occupying{false};
    auto hold = SubmitOccupyingTask(pool, occupying, std::chrono::milliseconds(150));
    ASSERT_TRUE(WaitUntil([&occupying] { return occupying.load(std::memory_order_acquire); },
                          std::chrono::seconds(2)));
    std::atomic<int> backlogCounter{0};
    auto backlog = SubmitIncrementTasks(pool, 400, backlogCounter);
    // 等待至少扩容出一条动态线程（快照包含 variable 线程）。
    EXPECT_TRUE(WaitUntil([&pool] {
        std::size_t variables = 0;
        for (const auto& s : pool.ThreadStates()) {
            if (s.name.rfind("tp-variable-", 0) == 0) ++variables;
        }
        return variables > 0;
    }, std::chrono::seconds(3)));

    ASSERT_TRUE(WaitUntil([&hold] {
        return hold.wait_for(std::chrono::milliseconds(0)) == std::future_status::ready;
    }, std::chrono::seconds(3)));
    EXPECT_NO_THROW(hold.get());
    for (auto& f : backlog) {
        ASSERT_EQ(std::future_status::ready, f.wait_for(std::chrono::seconds(3)));
        EXPECT_NO_THROW(f.get());
    }

    // 空闲后动态线程应被回收（eStopped 被判定并移除）。
    EXPECT_TRUE(WaitUntil([&pool] {
        std::size_t variables = 0;
        for (const auto& s : pool.ThreadStates()) {
            if (s.name.rfind("tp-variable-", 0) == 0) ++variables;
        }
        return variables == 0;
    }, std::chrono::seconds(5)));
}

TEST(ThreadPoolConfigTest, WaitTimeoutValuesKeepPoolResponsive) {
    // 回归 CHANGELOG §6：负值夹取为 1ms；0/1/250ms 三种取值下池仍及时消费积压。
    for (int ms : {-5, 0, 1, 250}) {
        ThreadPoolConfig cfg;
        cfg.MinThreadCount(2).MaxThreadCount(2).EnableMonitor(false)
            .WaitTimeout(std::chrono::milliseconds(ms));
        const auto effective = cfg.WaitTimeout();
        EXPECT_GE(effective.count(), 0);
        if (ms < 0) {
            EXPECT_EQ(1, effective.count());  // 负值夹取为 1ms
        }

        ThreadPool pool(cfg);
        std::atomic<int> counter{0};
        auto futures = SubmitIncrementTasks(pool, 50, counter);
        for (auto& f : futures) {
            ASSERT_EQ(std::future_status::ready, f.wait_for(std::chrono::seconds(3)));
            EXPECT_NO_THROW(f.get());
        }
        EXPECT_EQ(50, counter.load());
    }
}

TEST(ThreadPoolTest, ThreadStatesExposeWorkerActivity) {
    // 阻塞任务在快照中 activity=execute，DumpThreadStates 输出同源。
    ThreadPool pool(FixedPoolConfig(2));
    std::atomic<bool> started{false};
    std::atomic<bool> release{false};
    auto hold = pool.SubmitJob([&] {
        started.store(true, std::memory_order_release);
        while (!release.load(std::memory_order_acquire)) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    });
    ASSERT_TRUE(WaitUntil([&started] { return started.load(std::memory_order_acquire); },
                          std::chrono::seconds(2)));

    auto states = pool.ThreadStates();
    ASSERT_EQ(2u, states.size());
    std::size_t executing = 0;
    for (const auto& s : states) {
        if (s.activity == WorkerActivity::eExecute) ++executing;
    }
    EXPECT_GE(executing, 1u);

    std::ostringstream os;
    pool.DumpThreadStates(os);
    const std::string dump = os.str();
    EXPECT_NE(std::string::npos, dump.find("tp-stable-"));
    EXPECT_NE(std::string::npos, dump.find("activity="));

    release.store(true, std::memory_order_release);
    ASSERT_EQ(std::future_status::ready, hold.wait_for(std::chrono::seconds(2)));
    EXPECT_NO_THROW(hold.get());
}

TEST(ThreadPoolTest, ThreadStatesIncludeMonitorThread) {
    ThreadPoolConfig cfg;
    cfg.MinThreadCount(1).MaxThreadCount(1).EnableMonitor(true)
        .CheckScalingTimeInterval(std::chrono::milliseconds(10));
    ThreadPool pool(cfg);

    EXPECT_TRUE(WaitUntil([&pool] {
        for (const auto& s : pool.ThreadStates()) {
            if (s.name == "tp-monitor") return true;
        }
        return false;
    }, std::chrono::seconds(2)));
    for (const auto& s : pool.ThreadStates()) {
        if (s.name == "tp-monitor") {
            EXPECT_EQ("running", s.status);
        }
    }
}

TEST(ThreadPoolTest, LogThreadStatesEmitsWarnings) {
    // 用 SetSink 捕获 WARN 行：头部 + 每线程一行。
    std::mutex mtx;
    std::vector<std::string> lines;
    const auto previousLevel = tplog::GetLevel();
    tplog::SetLevel(tplog::LogLevel::eWarn);
    tplog::SetSink([&](tplog::LogLevel level, const std::string& message) {
        if (level == tplog::LogLevel::eWarn) {
            std::lock_guard<std::mutex> lock(mtx);
            lines.push_back(message);
        }
    });

    {
        ThreadPool pool(FixedPoolConfig(2));
        pool.LogThreadStates("diagnostic");
    }

    tplog::SetSink({});
    tplog::SetLevel(previousLevel);

    std::lock_guard<std::mutex> lock(mtx);
    ASSERT_GE(lines.size(), 3u);  // 1 头部 + 2 worker
    EXPECT_NE(std::string::npos, lines[0].find("thread states"));
    EXPECT_NE(std::string::npos, lines[0].find("diagnostic"));
    std::size_t workerLines = 0;
    for (const auto& line : lines) {
        if (line.find("tp-stable-") != std::string::npos) ++workerLines;
    }
    EXPECT_EQ(2u, workerLines);
}
