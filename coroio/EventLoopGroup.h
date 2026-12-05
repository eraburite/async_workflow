#pragma once

#include <atomic>
#include <coroutine>
#include <cstddef>
#include <memory>
#include <mutex>
#include <string_view>
#include <thread>
#include <vector>

#include "coroio/EventLoop.h"

namespace coroio {

// shard 分片调度器：持有 N 个独立 EventLoop，每个循环跑在自己的反应堆线程上。
// 路由口径：字符串 key 走 std::hash 取模；整数 shard 直接取模。同一个 key
// 永远落到同一个 shard，从而在协程层面获得稳定的恢复线程。
class EventLoopGroup {
public:
    explicit EventLoopGroup(std::size_t shardCount);
    ~EventLoopGroup();

    EventLoopGroup(const EventLoopGroup&) = delete;
    EventLoopGroup& operator=(const EventLoopGroup&) = delete;
    EventLoopGroup(EventLoopGroup&&) = delete;
    EventLoopGroup& operator=(EventLoopGroup&&) = delete;

    // 启动所有反应堆线程，返回时每个 EventLoop 都处于 running 状态。
    void start();
    // 停止所有反应堆线程并 join；退出前各循环仍会排空已入队的续延。
    void stop();

    std::size_t shardCount() const noexcept { return loops_.size(); }
    bool running() const noexcept { return running_.load(std::memory_order_acquire); }

    std::size_t shardOf(std::string_view key) const noexcept;
    std::size_t shardOf(std::size_t index) const noexcept;

    EventLoop& loop(std::size_t shard) const;
    EventLoop& loopFor(std::string_view key) const;
    EventLoop& loopFor(std::size_t index) const;

    void enqueue(std::size_t shard, std::coroutine_handle<> handle) const;
    void enqueue(std::string_view key, std::coroutine_handle<> handle) const;

    // Task 只需提供 startOn(EventLoop&)；这里避免了对 CoroTask 头文件的硬依赖。
    template <class Task>
    void startOn(Task& task, std::string_view key) const {
        task.startOn(loopFor(key));
    }

    template <class Task>
    void startOn(Task& task, std::size_t index) const {
        task.startOn(loopFor(index));
    }

    std::vector<std::thread::id> threadIds() const;
    std::vector<std::size_t> resumedCounts() const noexcept;

private:
    std::vector<std::unique_ptr<EventLoop>> loops_;
    std::vector<std::thread> threads_;
    std::atomic<bool> running_{false};
    mutable std::mutex mtx_;
};

}  // namespace coroio
