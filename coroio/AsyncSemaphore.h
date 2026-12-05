#pragma once

#include <coroutine>
#include <cstddef>
#include <deque>
#include <mutex>
#include <utility>

#include "coroio/EventLoop.h"

namespace coroio {

// 协程感知的计数信号量。默认把等待者恢复投递到 EventLoop；无反应堆时就地恢复。
class AsyncSemaphore {
public:
    explicit AsyncSemaphore(ptrdiff_t initial = 0, EventLoop* loop = nullptr)
        : permits_(initial), loop_(detail::resolveLoop(loop)) {}

    struct Waiter {
        std::coroutine_handle<> handle;
        EventLoop* loop;
    };

    struct Awaiter {
        AsyncSemaphore* sem;

        // 快路径：抢占一个配额。
        bool await_ready() {
            std::lock_guard<std::mutex> lock(sem->mtx_);
            if (sem->permits_ > 0) {
                --sem->permits_;
                return true;
            }
            return false;
        }

        void await_suspend(std::coroutine_handle<> h) {
            bool immediate = false;
            {
                std::lock_guard<std::mutex> lock(sem->mtx_);
                // double-check：挂起窗口内 release() 可能已经到达。
                if (sem->permits_ > 0) {
                    --sem->permits_;
                    immediate = true;
                } else {
                    // 记录等待者所属 shard：release() 可能发生在另一个 shard 上。
                    sem->waiters_.push_back({h, detail::resolveLoop(nullptr)});
                }
            }
            if (immediate) {
                sem->resume(h, detail::resolveLoop(nullptr));
            }
        }

        void await_resume() noexcept {}
    };

    Awaiter acquire() { return Awaiter{this}; }

    // 唤醒等待者：配额直接转移给队首，不回滚计数。
    void release(ptrdiff_t n = 1) {
        std::deque<Waiter> ready;
        {
            std::lock_guard<std::mutex> lock(mtx_);
            if (n <= 0) {
                return;
            }
            permits_ += n;
            while (permits_ > 0 && !waiters_.empty()) {
                Waiter waiter = waiters_.front();
                waiters_.pop_front();
                --permits_;
                ready.push_back(waiter);
            }
        }
        for (const Waiter& waiter : ready) {
            resume(waiter.handle, waiter.loop);
        }
    }

    ptrdiff_t available() const {
        std::lock_guard<std::mutex> lock(mtx_);
        return permits_;
    }

    AsyncSemaphore(const AsyncSemaphore&) = delete;
    AsyncSemaphore& operator=(const AsyncSemaphore&) = delete;

private:
    void resume(std::coroutine_handle<> h, EventLoop* waiterLoop) {
        if (!h) {
            return;
        }
        EventLoop* target = waiterLoop ? waiterLoop : loop_;
        if (target && target->running()) {
            target->enqueue(h);
        } else {
            h.resume();
        }
    }

    mutable std::mutex mtx_;
    ptrdiff_t permits_;
    std::deque<Waiter> waiters_;
    EventLoop* loop_;
};

}  // namespace coroio
