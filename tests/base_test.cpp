// base 层基础设施 gtest：27 个用例，用例名与目的见 doc/TESTS.md §1。
// 只使用经典 gtest 宏（TEST / EXPECT_* / ASSERT_* / SUCCEED），兼容 gtest 1.7。

#include <atomic>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <functional>
#include <iostream>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "gtest/gtest.h"

#include "base/CompilerHints.h"
#include "base/Distance.h"
#include "base/IEventPump.h"
#include "base/LifetimeGuard.h"
#include "base/LruCache.h"
#include "base/Random.h"
#include "base/Stopwatch.h"
#include "base/TSynchronize.h"
#include "base/Trie.h"
#include "base/UniqueVector.h"
#include "base/queue/CircularQueue.h"
#include "base/queue/TPriorityQueue.h"
#include "base/queue/TRingBufferQueue.h"
#include "base/queue/ThreadSafeDeQueue.h"

// ---------------------------------------------------------------------------
// CompilerHintsTest
// ---------------------------------------------------------------------------

TEST(CompilerHintsTest, MacrosPreserveConditionValue) {
    // 提示宏必须保留复合条件的括号：若展开成 __builtin_expect(a == 1, 1) && b == 1
    // 之类，b 的值就会改变整个表达式。
    int a = 1;
    int b = 1;
    EXPECT_TRUE(LIKELY(a == 1 && b == 1));
    EXPECT_TRUE(UNLIKELY(a == 1 && b == 1));

    b = 2;
    EXPECT_FALSE(LIKELY(a == 1 && b == 1));
    EXPECT_FALSE(UNLIKELY(a == 1 && b == 1));

    a = 2;
    EXPECT_FALSE(LIKELY(a == 1 && b == 1));
    EXPECT_FALSE(UNLIKELY(a == 1 && b == 1));

    a = 1;
    b = 1;
    EXPECT_TRUE(LIKELY((a == 1) && (b == 1)));
    EXPECT_TRUE(UNLIKELY((a == 1) && (b == 1)));
}

// ---------------------------------------------------------------------------
// LifetimeGuardTest
// ---------------------------------------------------------------------------

TEST(LifetimeGuardTest, RunsOnScopeExit) {
    int called = 0;
    {
        auto guard = make_guard([&called] { ++called; });
        EXPECT_EQ(called, 0);
    }
    EXPECT_EQ(called, 1);

    // 移动后只有最终持有者执行一次。
    int moved_called = 0;
    {
        auto first = make_guard([&moved_called] { ++moved_called; });
        auto second = std::move(first);
        EXPECT_FALSE(static_cast<bool>(first));
        EXPECT_TRUE(static_cast<bool>(second));
    }
    EXPECT_EQ(moved_called, 1);
}

TEST(LifetimeGuardTest, DismissSkipsCallback) {
    int called = 0;
    {
        auto guard = make_guard([&called] { ++called; });
        guard.dismiss();
        EXPECT_FALSE(static_cast<bool>(guard));
    }
    EXPECT_EQ(called, 0);
}

TEST(LifetimeGuardTest, SwallowsCallbackException) {
    int called = 0;
    {
        // 回调抛出的异常不得越过析构函数（析构隐式 noexcept，外泄即 terminate）。
        auto guard = make_guard([&called] {
            ++called;
            throw std::runtime_error("guard callback failure");
        });
        EXPECT_TRUE(static_cast<bool>(guard));
    }
    EXPECT_EQ(called, 1);
    SUCCEED();
}

// ---------------------------------------------------------------------------
// TSynchronizeTest
// ---------------------------------------------------------------------------

TEST(TSynchronizeTest, SpinLockMutualExclusion) {
    TSpinLock lock;
    EXPECT_TRUE(lock.try_lock());
    EXPECT_FALSE(lock.try_lock());
    lock.unlock();

    int counter = 0;
    const int kThreads = 2;
    const int kIncrements = 20000;
    auto worker = [&] {
        for (int i = 0; i < kIncrements; ++i) {
            std::lock_guard<TSpinLock> guard(lock);
            ++counter;
        }
    };

    std::thread t1(worker);
    std::thread t2(worker);
    t1.join();
    t2.join();
    EXPECT_EQ(counter, kThreads * kIncrements);
}

TEST(TSynchronizeTest, SemaphoreBlocksUntilSignal) {
    TSemaphore sem;
    std::atomic<bool> returned{false};
    std::thread waiter([&] {
        sem.wait();
        returned.store(true);
    });

    // 给等待者足够时间进入 wait；若无许可就返回则立即失败。
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    EXPECT_FALSE(returned.load());

    sem.signal();
    waiter.join();
    EXPECT_TRUE(returned.load());
}

TEST(TSynchronizeTest, SemaphoreTimedWait) {
    TSemaphore sem;
    // 不用负值：负值在实现里是无限等待。
    EXPECT_FALSE(sem.wait_for(20));

    sem.signal();
    tpbase::Stopwatch sw;
    EXPECT_TRUE(sem.wait_for(1000));
    EXPECT_LT(sw.elapsedMs(), 500.0);

    // 许可已被消费，没有新 signal 时再次限时等待仍应超时。
    EXPECT_FALSE(sem.wait_for(10));
}

// ---------------------------------------------------------------------------
// QueueTest
// ---------------------------------------------------------------------------

TEST(QueueTest, DequeueFifoAndLifo) {
    ThreadSafeDeQueue<int> q;
    q.push_back(1);
    q.push_back(2);
    q.push_front(0);  // 队首抢占：[0, 1, 2]
    EXPECT_EQ(q.size(), 3u);

    auto value = q.pop_front();
    ASSERT_TRUE(value.has_value());
    EXPECT_EQ(*value, 0);
    value = q.pop_front();
    ASSERT_TRUE(value.has_value());
    EXPECT_EQ(*value, 1);

    // 从队尾窃取最后一个元素。
    auto stolen = q.try_pop_back();
    ASSERT_TRUE(stolen.has_value());
    EXPECT_EQ(*stolen, 2);
    EXPECT_TRUE(q.empty());
    EXPECT_FALSE(q.try_pop_back().has_value());
}

TEST(QueueTest, DequeueTimedPopTimesOut) {
    ThreadSafeDeQueue<int> q;
    tpbase::Stopwatch sw;
    auto value = q.pop_front(30);
    EXPECT_FALSE(value.has_value());
    EXPECT_GE(sw.elapsedMs(), 15.0);

    // 计时等待必须真被 push 唤醒，而不是只能超时。
    q.push_back(7);
    auto woken = q.pop_front(1000);
    ASSERT_TRUE(woken.has_value());
    EXPECT_EQ(*woken, 7);
}

TEST(QueueTest, DequeueDiscardAndCount) {
    ThreadSafeDeQueue<int> q;
    EXPECT_EQ(q.discardAndCount(), 0u);
    q.push_back(1);
    q.push_back(2);
    q.push_back(3);
    EXPECT_EQ(q.size(), 3u);
    EXPECT_EQ(q.discardAndCount(), 3u);
    EXPECT_TRUE(q.empty());
    EXPECT_FALSE(q.try_pop_front().has_value());

    // 与 push 并发时计数不丢不重：丢弃数 + 残留数 == 总数。
    ThreadSafeDeQueue<int> concurrent;
    const int kTotal = 1000;
    std::atomic<bool> done{false};
    std::thread producer([&] {
        for (int i = 0; i < kTotal; ++i) {
            concurrent.push_back(i);
        }
        done.store(true);
    });

    std::size_t discarded = 0;
    while (!done.load() || !concurrent.empty()) {
        discarded += concurrent.discardAndCount();
        std::this_thread::yield();
    }
    producer.join();
    discarded += concurrent.discardAndCount();
    EXPECT_EQ(discarded + concurrent.size(), static_cast<std::size_t>(kTotal));
}

TEST(QueueTest, DequeueStopWakesWaiter) {
    ThreadSafeDeQueue<int> q;
    std::atomic<bool> returned{false};
    std::optional<int> result;
    std::thread waiter([&] {
        result = q.pop_front();
        returned.store(true);
    });

    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    EXPECT_FALSE(returned.load());

    q.stop();
    waiter.join();
    EXPECT_TRUE(returned.load());
    EXPECT_FALSE(result.has_value());
    EXPECT_TRUE(q.stopped());
    EXPECT_FALSE(q.try_pop_front().has_value());
}

TEST(QueueTest, PriorityQueueOrdersByComparator) {
    TPriorityQueue<int> q;
    EXPECT_FALSE(q.try_pop().has_value());
    q.push(5);
    q.push(1);
    q.push(3);
    q.push(2);
    EXPECT_EQ(q.size(), 4u);

    const int expected[] = {1, 2, 3, 5};
    for (int want : expected) {
        auto value = q.try_pop();
        ASSERT_TRUE(value.has_value());
        EXPECT_EQ(*value, want);
    }
    EXPECT_FALSE(q.try_pop().has_value());
    EXPECT_TRUE(q.empty());

    // 显式 Compare 生效：greater 让数值大者先出。
    TPriorityQueue<int, std::greater<int>> reversed;
    reversed.push(1);
    reversed.push(3);
    reversed.push(2);
    auto first = reversed.try_pop();
    ASSERT_TRUE(first.has_value());
    EXPECT_EQ(*first, 3);
    auto second = reversed.try_pop();
    ASSERT_TRUE(second.has_value());
    EXPECT_EQ(*second, 2);
}

TEST(QueueTest, CircularQueueOverwritesOldestWhenFull) {
    CircularQueue<int> q(3);
    EXPECT_TRUE(q.empty());
    EXPECT_EQ(q.capacity(), 3u);
    EXPECT_EQ(q.overrun_counter(), 0u);

    q.push_back(1);
    q.push_back(2);
    q.push_back(3);
    EXPECT_TRUE(q.full());
    EXPECT_EQ(q.front(), 1);

    q.push_back(4);  // 写满后覆盖最旧的 1，head 前移。
    EXPECT_EQ(q.size(), 3u);
    EXPECT_EQ(q.overrun_counter(), 1u);
    EXPECT_EQ(q.front(), 2);
    EXPECT_EQ(q.try_front().value_or(-1), 2);

    const int expected[] = {2, 3, 4};
    for (int want : expected) {
        auto value = q.pop_front();
        ASSERT_TRUE(value.has_value());
        EXPECT_EQ(*value, want);
    }
    EXPECT_FALSE(q.pop_front().has_value());

    q.reset_overrun_counter();
    EXPECT_EQ(q.overrun_counter(), 0u);
}

TEST(QueueTest, RingBufferPushOrDiscardAndPop) {
    TRingBufferQueue<int> q(2);
    EXPECT_TRUE(q.push_or_discard(1));
    EXPECT_TRUE(q.push_or_discard(2));
    EXPECT_TRUE(q.full());

    // 满时丢弃新元素并计数，队列内容不变。
    EXPECT_FALSE(q.push_or_discard(3));
    EXPECT_EQ(q.discard_counter(), 1u);
    EXPECT_EQ(q.size(), 2u);

    auto value = q.pop(100);
    ASSERT_TRUE(value.has_value());
    EXPECT_EQ(*value, 1);
    value = q.pop(100);
    ASSERT_TRUE(value.has_value());
    EXPECT_EQ(*value, 2);
    EXPECT_TRUE(q.empty());

    // 空队列上的限时 pop 超时返回空值。
    tpbase::Stopwatch sw;
    auto timed = q.pop(20);
    EXPECT_FALSE(timed.has_value());
    EXPECT_GE(sw.elapsedMs(), 10.0);
}

// ---------------------------------------------------------------------------
// EventPumpTest
// ---------------------------------------------------------------------------

TEST(EventPumpTest, OpenWakeWaitRoundtrip) {
    auto pump = tpbase::createEventPump();
    if (!pump) {
        std::cout << "[EventPumpTest] createEventPump() returned null, skip body\n";
        return;
    }

    ASSERT_TRUE(pump->open());
    EXPECT_FALSE(pump->wait(20));  // 无人唤醒时超时返回 false。
    pump->wake();
    EXPECT_TRUE(pump->wait(1000));
    pump->close();
}

TEST(EventPumpTest, CrossThreadWake) {
    auto pump = tpbase::createEventPump();
    if (!pump) {
        std::cout << "[EventPumpTest] createEventPump() returned null, skip body\n";
        return;
    }

    ASSERT_TRUE(pump->open());
    std::thread waker([&] {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
        pump->wake();
    });
    EXPECT_TRUE(pump->wait(1000));
    waker.join();
    pump->close();
}

TEST(EventPumpTest, MultipleWakesMayCoalesce) {
    auto pump = tpbase::createEventPump();
    if (!pump) {
        std::cout << "[EventPumpTest] createEventPump() returned null, skip body\n";
        return;
    }

    ASSERT_TRUE(pump->open());
    pump->wake();
    pump->wake();
    pump->wake();

    // 三次 wake 允许被一次 wait 合并消费：只断言第一次一定被唤醒。
    EXPECT_TRUE(pump->wait(1000));
    // 后续 wait 超时与否都是契约允许的行为，故不断言、仅打印。
    const bool again = pump->wait(20);
    std::cout << "[EventPumpTest] second wait after 3 wakes: "
              << (again ? "awake" : "timeout") << "\n";
    SUCCEED();
    pump->close();
}

TEST(EventPumpTest, ConcurrentWakeDuringOpenIsSafe) {
    // 回归 CHANGELOG §3：open() 入口即发布 m_open、随后才创建 fd/HANDLE，
    // 并发 wake 会读写半初始化资源。修复后 open/close/wake 加互斥，
    // m_open 在资源就绪后才置位。本用例压测竞争窗口不崩溃/不死锁，
    // 且 open 之后的 wake 仍可靠送达。
    auto pump = tpbase::createEventPump();
    if (!pump) {
        std::cout << "[EventPumpTest] createEventPump() returned null, skip body\n";
        return;
    }

    constexpr int kRounds = 200;
    for (int round = 0; round < kRounds; ++round) {
        std::atomic<bool> go{false};
        std::thread waker([&] {
            while (!go.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            for (int i = 0; i < 50; ++i) {
                pump->wake();  // 竞争 open 初始化 / 已 open / close 各阶段
            }
        });
        go.store(true, std::memory_order_release);
        ASSERT_TRUE(pump->open());
        waker.join();
        pump->close();
    }

    // open 完成之后的 wake 必须可靠送达（合并语义下至少唤醒一次）。
    ASSERT_TRUE(pump->open());
    pump->wake();
    EXPECT_TRUE(pump->wait(1000));
    pump->close();
}

// ---------------------------------------------------------------------------
// ContainerTest
// ---------------------------------------------------------------------------

TEST(ContainerTest, LruCacheEvictsLeastRecent) {
    tpbase::LruCache<int, int> cache(3);
    cache.put(1, 10);
    cache.put(2, 20);
    cache.put(3, 30);
    EXPECT_EQ(cache.size(), 3u);

    // get 刷新热度：1 变成最近使用，于是最久未用的是 2 而非最早插入的 1。
    auto* value = cache.get(1);
    ASSERT_TRUE(value != nullptr);
    EXPECT_EQ(*value, 10);

    cache.put(4, 40);
    EXPECT_EQ(cache.size(), 3u);
    EXPECT_FALSE(cache.contains(2));
    EXPECT_TRUE(cache.contains(1));
    EXPECT_TRUE(cache.contains(3));
    EXPECT_TRUE(cache.contains(4));

    value = cache.get(3);
    ASSERT_TRUE(value != nullptr);
    EXPECT_EQ(*value, 30);
    cache.put(5, 50);
    EXPECT_FALSE(cache.contains(1));
    EXPECT_TRUE(cache.contains(3));
    EXPECT_TRUE(cache.contains(4));
    EXPECT_TRUE(cache.contains(5));
}

TEST(ContainerTest, TrieSearchPrefix) {
    tpbase::Trie<int> trie;
    EXPECT_TRUE(trie.insert("app", 1));
    EXPECT_TRUE(trie.insert("apple", 2));

    EXPECT_TRUE(trie.startsWith("app"));
    EXPECT_TRUE(trie.startsWith("ap"));
    EXPECT_TRUE(trie.startsWith("apple"));
    EXPECT_FALSE(trie.startsWith("application"));
    EXPECT_FALSE(trie.startsWith("b"));

    auto* value = trie.search("app");
    ASSERT_TRUE(value != nullptr);
    EXPECT_EQ(*value, 1);
    value = trie.search("apple");
    ASSERT_TRUE(value != nullptr);
    EXPECT_EQ(*value, 2);

    // 重复插入返回 false，源码会覆盖既有 value（不是保留旧值）。
    EXPECT_FALSE(trie.insert("app", 3));
    value = trie.search("app");
    ASSERT_TRUE(value != nullptr);
    EXPECT_EQ(*value, 3);

    // "appl" 是前缀存在但不是完整词：startsWith 为真、search 为空。
    EXPECT_TRUE(trie.startsWith("appl"));
    EXPECT_TRUE(trie.search("appl") == nullptr);
    EXPECT_FALSE(trie.contains("appl"));
    EXPECT_TRUE(trie.search("application") == nullptr);
}

TEST(ContainerTest, UniqueVectorKeepsOrder) {
    tpbase::UniqueVector<int> v{3, 1, 3, 2, 1, 4, 2};
    EXPECT_EQ(v.size(), 4u);
    EXPECT_EQ(v[0], 3);
    EXPECT_EQ(v[1], 1);
    EXPECT_EQ(v[2], 2);
    EXPECT_EQ(v[3], 4);

    EXPECT_FALSE(v.push_back(3));
    EXPECT_TRUE(v.push_back(5));
    EXPECT_EQ(v.size(), 5u);
    EXPECT_EQ(v[4], 5);
    EXPECT_TRUE(v.contains(1));
    EXPECT_FALSE(v.contains(99));
}

// ---------------------------------------------------------------------------
// AlgorithmTest
// ---------------------------------------------------------------------------

TEST(AlgorithmTest, Distances) {
    const std::vector<double> origin{0.0, 0.0};
    const std::vector<double> point{3.0, 4.0};  // 3-4-5 直角三角形
    EXPECT_NEAR(tpbase::euclideanDistance(origin, point), 5.0, 1e-9);
    EXPECT_NEAR(tpbase::manhattanDistance(origin, point), 7.0, 1e-9);

    const std::vector<double> a{1.0, 2.0};
    const std::vector<double> same{2.0, 4.0};   // 同向：余弦距离 0
    const std::vector<double> perp{2.0, -1.0};  // 垂直：余弦距离 1
    EXPECT_NEAR(tpbase::cosineDistance(a, same), 0.0, 1e-9);
    EXPECT_NEAR(tpbase::cosineDistance(a, perp), 1.0, 1e-9);
    EXPECT_NEAR(tpbase::cosineDistance(origin, point), 1.0, 1e-9);  // 零向量
}

TEST(AlgorithmTest, DistanceCalculatorBatchAndTypes) {
    const std::vector<std::vector<double>> left{
        {0.0, 0.0}, {3.0, 4.0}, {1.0, 0.0}, {1.0, 2.0}};
    const std::vector<std::vector<double>> right{
        {3.0, 4.0}, {0.0, 0.0}, {2.0, 0.0}, {5.0}};  // 最后一项维度不一致

    tpbase::DistanceCalculator euclid(tpbase::DistanceType::Euclidean);
    EXPECT_TRUE(euclid.type() == tpbase::DistanceType::Euclidean);
    EXPECT_NEAR(euclid(left[0], right[0]), 5.0, 1e-9);
    auto re = euclid.calculateBatch(left, right);
    ASSERT_EQ(re.size(), 4u);
    EXPECT_NEAR(re[0], 5.0, 1e-9);
    EXPECT_NEAR(re[1], 5.0, 1e-9);
    EXPECT_NEAR(re[2], 1.0, 1e-9);
    EXPECT_NEAR(re[3], 0.0, 1e-9);  // 维度不一致返回 0

    tpbase::DistanceCalculator manhattan(tpbase::DistanceType::Manhattan);
    EXPECT_TRUE(manhattan.Type() == tpbase::DistanceType::Manhattan);
    auto rm = manhattan.batchCalculate(left, right);
    ASSERT_EQ(rm.size(), 4u);
    EXPECT_NEAR(rm[0], 7.0, 1e-9);
    EXPECT_NEAR(rm[1], 7.0, 1e-9);
    EXPECT_NEAR(rm[2], 1.0, 1e-9);
    EXPECT_NEAR(rm[3], 0.0, 1e-9);

    tpbase::DistanceCalculator cosine(tpbase::DistanceType::Cosine);
    EXPECT_TRUE(cosine.type() == tpbase::DistanceType::Cosine);
    auto rc = cosine.calculateBatch(left, right);
    ASSERT_EQ(rc.size(), 4u);
    EXPECT_NEAR(rc[0], 1.0, 1e-9);
    EXPECT_NEAR(rc[1], 1.0, 1e-9);
    EXPECT_NEAR(rc[2], 0.0, 1e-9);
    EXPECT_NEAR(rc[3], 0.0, 1e-9);

    // 批量外层长度不一致时按较短者处理。
    auto shorter = euclid.calculateBatch(
        std::vector<std::vector<double>>{{0.0, 0.0}}, right);
    EXPECT_EQ(shorter.size(), 1u);
}

// ---------------------------------------------------------------------------
// RandomTest
// ---------------------------------------------------------------------------

TEST(RandomTest, RangeIntWithinBounds) {
    EXPECT_EQ(tpbase::random::rangeInt(7, 7), 7);

    bool in_range = true;
    for (int i = 0; i < 1000; ++i) {
        const int v = tpbase::random::rangeInt(-3, 5);
        in_range = in_range && (v >= -3 && v <= 5);
    }
    EXPECT_TRUE(in_range);

    // 参数顺序颠倒时实现会自动交换，仍应落在闭区间内。
    bool swapped_in_range = true;
    for (int i = 0; i < 200; ++i) {
        const int v = tpbase::random::rangeInt(5, -3);
        swapped_in_range = swapped_in_range && (v >= -3 && v <= 5);
    }
    EXPECT_TRUE(swapped_in_range);
}

TEST(RandomTest, UniformInUnitInterval) {
    bool in_unit = true;
    for (int i = 0; i < 1000; ++i) {
        const double v = tpbase::random::uniform();
        in_unit = in_unit && (v >= 0.0 && v < 1.0);
    }
    EXPECT_TRUE(in_unit);
}

TEST(RandomTest, ThreadSafeUnderConcurrency) {
    std::atomic<bool> ok{true};
    auto worker = [&ok](int lo, int hi) {
        for (int i = 0; i < 5000; ++i) {
            const int v = tpbase::random::rangeInt(lo, hi);
            if (v < lo || v > hi) {
                ok.store(false);
            }
            const double u = tpbase::random::uniform();
            if (u < 0.0 || u >= 1.0) {
                ok.store(false);
            }
        }
    };

    std::thread t1(worker, -10, 10);
    std::thread t2(worker, 100, 200);
    std::thread t3(worker, -5, 0);
    t1.join();
    t2.join();
    t3.join();
    EXPECT_TRUE(ok.load());
}

// ---------------------------------------------------------------------------
// TimeTest
// ---------------------------------------------------------------------------

TEST(TimeTest, StopwatchMeasures) {
    tpbase::Stopwatch sw;
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
    EXPECT_GE(sw.elapsedMs(), 5.0);
    EXPECT_GE(sw.elapsedUs(), 5000.0);
    EXPECT_GE(sw.elapsedNs(), 5000000.0);
}
