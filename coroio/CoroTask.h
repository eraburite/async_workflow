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
//
// 生命周期铁律（见 CHANGELOG §1）：
// - 协程一旦启动（started=true），帧的所有权属运行时；完成（final_suspend=suspend_never）
//   时由"最后一次 resume 该协程的线程"在 resume() 尾部自动销毁。
// - 因此任何线程都不得对已启动帧调用 handle.destroy()：那会与恢复线程写返回槽竞态，
//   造成 heap-use-after-free。destroyIfSafe() 只处理从未启动的帧。
// - 代价：启动后永久挂起且无人恢复的帧会泄漏；调用方必须收割（get()/await），
//   这与既有契约一致。
template <class T>
struct TaskState {
    std::promise<T> result;
    std::atomic<bool> finished{false};
    std::atomic<bool> started{false};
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

    // 完成即由恢复线程在 resume() 尾部释放帧。
    // 不能用对称转移：那会让 finished 在 await_suspend 内发布，owner 线程看到后
    // 立即 destroy 帧，而恢复线程尚未退出收尾代码（写返回槽）→ UAF。
    std::suspend_never final_suspend() noexcept { return {}; }

    void publishFinished() noexcept {
        st->finished.store(true, std::memory_order_release);
    }

    void resumeContinuation() {
        std::coroutine_handle<> cont;
        {
            std::lock_guard<std::mutex> lock(st->mtx);
            cont = st->continuation;
            st->continuation = {};
        }
        if (!cont) {
            return;
        }
        // 续延仍回到"当前恢复线程"所属的 shard；无 loop 时直接就地恢复。
        EventLoop* loop = detail::resolveLoop(nullptr);
        if (loop && loop->running()) {
            loop->enqueue(cont);
        } else {
            cont.resume();
        }
    }

    void unhandled_exception() {
        st->result.set_exception(std::current_exception());
        publishFinished();
        resumeContinuation();
    }
};

template <class T, class Task>
struct CoroPromise : CoroPromiseBase<T, Task, CoroPromise<T, Task>> {
    template <class U>
    void return_value(U&& value) {
        this->st->result.set_value(std::forward<U>(value));
        this->publishFinished();
        this->resumeContinuation();
    }
};

// void 特化：promise 只有 return_void（MSVC 不允许同一 promise 同时声明两者）。
template <class Task>
struct CoroPromise<void, Task> : CoroPromiseBase<void, Task, CoroPromise<void, Task>> {
    void return_void() {
        this->st->result.set_value();
        this->publishFinished();
        this->resumeContinuation();
    }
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

    CoroTaskBase(Handle h, std::shared_ptr<State> st)
        : handle_(h), st_(std::move(st)), fut_(st_->result.get_future()) {}

    void markStarted() noexcept {
        if (st_) {
            st_->started.store(true, std::memory_order_release);
        }
    }

    void destroyIfSafe() noexcept {
        if (!handle_ || !st_) {
            return;
        }
        // 只有从未启动的帧才归本对象所有；已启动帧由运行时在 resume() 尾部释放，
        // 这里若 destroy 会与恢复线程 double-free / use-after-free。
        if (!st_->started.load(std::memory_order_acquire)) {
            handle_.destroy();
        }
        handle_ = {};
    }

public:
    static Derived create(Handle h, std::shared_ptr<State> st) {
        return Derived(h, std::move(st));
    }

    CoroTaskBase() = default;

    CoroTaskBase(CoroTaskBase&& other) noexcept
        : handle_(other.handle_),
          st_(std::move(other.st_)),
          fut_(std::move(other.fut_)) {
        other.handle_ = {};
    }

    CoroTaskBase& operator=(CoroTaskBase&& other) noexcept {
        if (this != &other) {
            destroyIfSafe();
            handle_ = other.handle_;
            st_ = std::move(other.st_);
            fut_ = std::move(other.fut_);
            other.handle_ = {};
        }
        return *this;
    }

    CoroTaskBase(const CoroTaskBase&) = delete;
    CoroTaskBase& operator=(const CoroTaskBase&) = delete;

    ~CoroTaskBase() { destroyIfSafe(); }

    // 当前线程同步驱动（惰性启动）。
    void start() {
        if (handle_ && !st_->finished.load(std::memory_order_acquire) &&
            !st_->started.load(std::memory_order_acquire)) {
            markStarted();
            handle_.resume();
        }
    }

    void startOn(EventLoop& loop) {
        if (handle_ && !st_->finished.load(std::memory_order_acquire) &&
            !st_->started.load(std::memory_order_acquire)) {
            markStarted();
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
            // double-check：注册窗口内可能已完成，completion 就拿不到续延。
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

        if (!st->finished.load(std::memory_order_acquire) &&
            !st->started.load(std::memory_order_acquire)) {
            markStarted();
            handle_.resume();
            // 之后不能触碰 this：完成路径可能已让外层续延销毁本任务对象。
        }
    }

    T await_resume() {
        // 帧由恢复线程在 resume() 尾部自动释放，这里不再销毁。
        return fut_.get();
    }

    // 驱动到完成并取结果；异常重新抛出。
    T get() {
        if (handle_ && !st_->finished.load(std::memory_order_acquire) &&
            !st_->started.load(std::memory_order_acquire)) {
            markStarted();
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
