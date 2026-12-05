#pragma once

#include <atomic>
#include <coroutine>
#include <exception>
#include <future>
#include <memory>
#include <mutex>
#include <type_traits>
#include <utility>

#include "coroio/EventLoop.h"

namespace coroio {

template <class T = void>
class CoroTask;

namespace detail {

// 共享状态：帧释放后仍可由 done()/await_resume() 查询结果。
template <class T>
struct TaskState {
    std::promise<T> result;
    std::atomic<bool> finished{false};
    std::atomic<bool> frameDestroyed{false};
    std::mutex mtx;
    std::coroutine_handle<> continuation{};
};

template <class T, class Task, class Derived>
struct CoroPromiseBase {
    using State = TaskState<T>;

    std::shared_ptr<State> st = std::make_shared<State>();

    Task get_return_object() {
        return Task::create(
            std::coroutine_handle<Derived>::from_promise(static_cast<Derived&>(*this)), st);
    }

    std::suspend_always initial_suspend() noexcept { return {}; }

    // 对称转移：完成时把续延交给 final_awaiter 返回的句柄，
    // 使 await_resume() 能安全销毁被等待任务的帧。
    struct FinalAwaiter {
        bool await_ready() const noexcept { return false; }

        std::coroutine_handle<> await_suspend(std::coroutine_handle<Derived> h) noexcept {
            State& s = *h.promise().st;
            s.finished.store(true, std::memory_order_release);
            std::coroutine_handle<> cont;
            {
                std::lock_guard<std::mutex> lock(s.mtx);
                cont = s.continuation;
                s.continuation = {};
            }
            return cont ? cont : std::noop_coroutine();
        }

        void await_resume() const noexcept {}
    };

    FinalAwaiter final_suspend() noexcept { return {}; }

    void unhandled_exception() { st->result.set_exception(std::current_exception()); }
};

template <class T, class Task>
struct CoroPromise : CoroPromiseBase<T, Task, CoroPromise<T, Task>> {
    template <class U>
    void return_value(U&& value) {
        this->st->result.set_value(std::forward<U>(value));
    }
};

// void 特化：promise 只有 return_void（MSVC 不允许同一 promise 同时声明两者）。
template <class Task>
struct CoroPromise<void, Task> : CoroPromiseBase<void, Task, CoroPromise<void, Task>> {
    void return_void() { this->st->result.set_value(); }
};

template <class T, class Derived>
class CoroTaskBase {
public:
    using promise_type = detail::CoroPromise<T, Derived>;

private:
    using Handle = std::coroutine_handle<promise_type>;
    using State = detail::TaskState<T>;

    Handle handle_{};
    std::shared_ptr<State> st_;
    std::future<T> fut_;
    bool started_ = false;

    CoroTaskBase(Handle h, std::shared_ptr<State> st)
        : handle_(h), st_(std::move(st)), fut_(st_->result.get_future()) {}

    void destroyIfSafe() noexcept {
        if (!handle_ || !st_) {
            return;
        }
        if (st_->frameDestroyed.load(std::memory_order_acquire)) {
            handle_ = {};
            return;
        }
        // 只在"从未启动"或"已停在 final_suspend"时销毁；
        // 挂在外部 await 上时销毁会与后端完成回调竞态，故主动放弃所有权。
        if (st_->finished.load(std::memory_order_acquire) || !started_) {
            if (!st_->frameDestroyed.exchange(true, std::memory_order_acq_rel)) {
                handle_.destroy();
            }
            handle_ = {};
        }
    }

public:
    static Derived create(Handle h, std::shared_ptr<State> st) {
        return Derived(h, std::move(st));
    }

    CoroTaskBase() = default;

    CoroTaskBase(CoroTaskBase&& other) noexcept
        : handle_(other.handle_),
          st_(std::move(other.st_)),
          fut_(std::move(other.fut_)),
          started_(other.started_) {
        other.handle_ = {};
        other.started_ = false;
    }

    CoroTaskBase& operator=(CoroTaskBase&& other) noexcept {
        if (this != &other) {
            destroyIfSafe();
            handle_ = other.handle_;
            st_ = std::move(other.st_);
            fut_ = std::move(other.fut_);
            started_ = other.started_;
            other.handle_ = {};
            other.started_ = false;
        }
        return *this;
    }

    CoroTaskBase(const CoroTaskBase&) = delete;
    CoroTaskBase& operator=(const CoroTaskBase&) = delete;

    ~CoroTaskBase() { destroyIfSafe(); }

    // 当前线程同步驱动（惰性启动）。
    void start() {
        if (handle_ && !st_->finished.load(std::memory_order_acquire) && !started_) {
            started_ = true;
            handle_.resume();
        }
    }

    void startOn(EventLoop& loop) {
        if (handle_ && !st_->finished.load(std::memory_order_acquire) && !started_) {
            started_ = true;
            loop.enqueue(handle_);
        }
    }

    bool await_ready() const noexcept {
        return !st_ || st_->finished.load(std::memory_order_acquire);
    }

    void await_suspend(std::coroutine_handle<> h) noexcept {
        std::shared_ptr<State> st = st_;
        if (!st) {
            return;
        }

        std::coroutine_handle<> ready{};
        {
            std::lock_guard<std::mutex> lock(st->mtx);
            st->continuation = h;
            // double-check：注册窗口内可能已完成，final_awaiter 就拿不到续延。
            if (st->finished.load(std::memory_order_acquire)) {
                st->continuation = {};
                ready = h;
            }
        }

        if (ready) {
            EventLoop* loop = detail::resolveLoop(nullptr);
            if (loop && loop->running()) {
                loop->enqueue(ready);
            } else {
                ready.resume();
            }
            return;
        }

        if (!st->finished.load(std::memory_order_acquire)) {
            started_ = true;
            handle_.resume();
            // 之后不能触碰 this：对称转移可能已让外层协程销毁本任务对象。
        }
    }

    T await_resume() {
        std::shared_ptr<State> st = st_;
        struct FrameGuard {
            Handle h;
            std::shared_ptr<State> s;
            ~FrameGuard() {
                if (h && s && !s->frameDestroyed.exchange(true, std::memory_order_acq_rel)) {
                    h.destroy();
                }
            }
        } guard{handle_, st};
        handle_ = {};
        return fut_.get();
    }

    // 驱动到完成并取结果；异常重新抛出。
    T get() {
        if (handle_ && !st_->finished.load(std::memory_order_acquire)) {
            started_ = true;
            handle_.resume();
        }
        return fut_.get();
    }

    // 帧释放后仍可查询。
    bool done() const noexcept {
        return !st_ || st_->finished.load(std::memory_order_acquire);
    }
};

}  // namespace detail

// ⚠ 生命周期铁律：协程体若经 lambda 捕获访问外部对象，必须让闭包活到协程完成
// （用具名闭包），或把数据作为协程形参传入。禁止 `[&]{...}()` 立即调用的临时闭包。
template <class T>
class CoroTask : public detail::CoroTaskBase<T, CoroTask<T>> {
    using Base = detail::CoroTaskBase<T, CoroTask<T>>;

public:
    using Base::Base;
    using promise_type = typename Base::promise_type;

    CoroTask() = default;
    CoroTask(CoroTask&&) noexcept = default;
    CoroTask& operator=(CoroTask&&) noexcept = default;
    CoroTask(const CoroTask&) = delete;
    CoroTask& operator=(const CoroTask&) = delete;
};

// void 特化（promise 侧走 return_void）。
template <>
class CoroTask<void> : public detail::CoroTaskBase<void, CoroTask<void>> {
    using Base = detail::CoroTaskBase<void, CoroTask<void>>;

public:
    using Base::Base;
    using promise_type = typename Base::promise_type;

    CoroTask() = default;
    CoroTask(CoroTask&&) noexcept = default;
    CoroTask& operator=(CoroTask&&) noexcept = default;
    CoroTask(const CoroTask&) = delete;
    CoroTask& operator=(const CoroTask&) = delete;
};

}  // namespace coroio
