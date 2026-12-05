#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <coroutine>
#include <cstddef>
#include <deque>
#include <memory>
#include <mutex>
#include <thread>

#include "base/IEventPump.h"

namespace coroio {

// 协程反应堆：单一恢复点。所有续延都收敛到调用 run() 的线程上 resume。
// 唤醒/等待使用 base 层事件泵；EventLoop 不感知 IO 后端。
class EventLoop {
public:
    EventLoop();
    static EventLoop& instance();

    // 当前线程正在运行的反应堆；供 shard 分片时解析默认恢复 sink。
    static EventLoop* current() noexcept;

    // 在当前线程运行反应堆，直到 stop() 被调用且就绪队列被清空。
    void run();
    void stop();

    // 线程安全：把句柄放入就绪队列并唤醒反应堆。
    void enqueue(std::coroutine_handle<> h);
    void wake();

    // 观测辅助（测试/示例用）。
    bool running() const noexcept { return running_.load(std::memory_order_acquire); }
    std::thread::id threadId() const noexcept {
        std::lock_guard<std::mutex> lock(mtx_);
        return reactorId_;
    }
    std::size_t resumedCount() const noexcept {
        return resumedCount_.load(std::memory_order_relaxed);
    }

    EventLoop(const EventLoop&) = delete;
    EventLoop& operator=(const EventLoop&) = delete;
    ~EventLoop();

private:
    void resumeBatch(std::deque<std::coroutine_handle<>>& batch);

    mutable std::mutex mtx_;
    std::deque<std::coroutine_handle<>> queue_;
    std::shared_ptr<tpbase::IEventPump> pump_;
    std::atomic<bool> running_{false};
    std::atomic<bool> started_{false};
    std::atomic<std::size_t> resumedCount_{0};
    std::thread::id reactorId_{};
    std::condition_variable cv_;
};

namespace detail {
// 默认 loop 解析：显式注入优先；否则取当前 shard 的反应堆；最后回落单例。
inline EventLoop* resolveLoop(EventLoop* loop) noexcept {
    return loop ? loop : (EventLoop::current() ? EventLoop::current() : &EventLoop::instance());
}
}  // namespace detail

}  // namespace coroio
