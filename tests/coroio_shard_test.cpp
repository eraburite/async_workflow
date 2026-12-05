// shard 分片调度测试：验证多 EventLoop 路由、恢复线程归属与信号量跨 shard 唤醒。
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <future>
#include <thread>
#include <unordered_set>
#include <vector>

#include "coroio/CoroIo.h"

namespace {

template <class T>
bool waitDone(const coroio::CoroTask<T>& task, std::chrono::milliseconds timeout) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (!task.done() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return task.done();
}

coroio::CoroTask<bool> resumedOnShard(coroio::EventLoop& expected, int value) {
    // AsyncOp 在协程体内构造：未注入 loop 时应绑定当前 shard 的反应堆。
    const int got = co_await coroio::AsyncOp<int>([](auto done) {
        std::thread([done = std::move(done)]() mutable { done(42, nullptr); }).detach();
    });
    co_return got == value && coroio::EventLoop::current() == &expected &&
        std::this_thread::get_id() == expected.threadId();
}

coroio::CoroTask<bool> waitsOnShard(coroio::AsyncSemaphore& sem,
                                     coroio::EventLoop& expected,
                                     std::atomic<int>* entered) {
    entered->fetch_add(1, std::memory_order_relaxed);
    co_await sem.acquire();
    co_return coroio::EventLoop::current() == &expected &&
        std::this_thread::get_id() == expected.threadId();
}

}  // namespace

TEST(CoroShardTest, StartsDistinctReactorsWithStableRouting) {
    coroio::EventLoopGroup group(3);
    group.start();

    EXPECT_TRUE(group.running());
    const std::size_t shardA = group.shardOf("shard-a");
    EXPECT_EQ(shardA, group.shardOf("shard-a"));
    EXPECT_EQ(shardA, group.shardOf(std::string_view("shard-a")));
    EXPECT_EQ(&group.loopFor("shard-a"), &group.loop(shardA));

    const auto ids = group.threadIds();
    ASSERT_EQ(ids.size(), 3u);
    std::unordered_set<std::thread::id> unique(ids.begin(), ids.end());
    EXPECT_EQ(unique.size(), 3u);
    EXPECT_EQ(group.resumedCounts().size(), 3u);

    group.stop();
    EXPECT_FALSE(group.running());
}

TEST(CoroShardTest, AsyncOpResumesOnOwningShard) {
    coroio::EventLoopGroup group(3);
    group.start();

    std::vector<coroio::CoroTask<bool>> tasks;
    tasks.reserve(3);
    for (std::size_t i = 0; i < 3; ++i) {
        tasks.push_back(resumedOnShard(group.loop(i), 42));
        group.startOn(tasks.back(), i);
    }

    for (auto& task : tasks) {
        ASSERT_TRUE(waitDone(task, std::chrono::seconds(3)));
        EXPECT_TRUE(task.get());
    }
    const auto counts = group.resumedCounts();
    ASSERT_EQ(counts.size(), 3u);
    for (std::size_t count : counts) {
        EXPECT_GT(count, 0u);
    }

    group.stop();
}

TEST(CoroShardTest, SemaphoreWaitersReturnToTheirOwnShard) {
    coroio::EventLoopGroup group(3);
    group.start();

    coroio::AsyncSemaphore sem(0);
    std::atomic<int> entered{0};
    std::vector<coroio::CoroTask<bool>> tasks;
    tasks.reserve(3);
    for (std::size_t i = 0; i < 3; ++i) {
        tasks.push_back(waitsOnShard(sem, group.loop(i), &entered));
        group.startOn(tasks.back(), i);
    }

    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
    while (entered.load(std::memory_order_relaxed) < 3 &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_EQ(entered.load(std::memory_order_relaxed), 3);
    sem.release(3);

    for (auto& task : tasks) {
        ASSERT_TRUE(waitDone(task, std::chrono::seconds(3)));
        EXPECT_TRUE(task.get());
    }
    EXPECT_EQ(sem.available(), 0);

    group.stop();
}
