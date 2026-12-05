#pragma once

#include <atomic>
#include <coroutine>
#include <exception>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <type_traits>
#include <utility>
#include <variant>

#include "coroio/EventLoop.h"

namespace coroio {

namespace detail {

template <class T>
struct AsyncOpCallback {
    using type = std::function<void(T, std::exception_ptr)>;
};
template <>
struct AsyncOpCallback<void> {
    using type = std::function<void(std::exception_ptr)>;
};

template <class T>
struct AsyncOpState {
    using Done = typename AsyncOpCallback<T>::type;
    using Value = std::conditional_t<std::is_void_v<T>, std::monostate, T>;

    std::function<void(Done)> submit;
    std::mutex mtx;
    std::atomic<bool> completed{false};
    bool submitted = false;
    bool resumed = false;
    std::coroutine_handle<> handle{};
    EventLoop* loop = nullptr;
    std::optional<Value> value;
    std::exception_ptr error;

    void complete(Value v, std::exception_ptr e) {
        std::coroutine_handle<> ready;
        {
            std::lock_guard<std::mutex> lock(mtx);
            value.emplace(std::move(v));
            error = e;
            completed.store(true, std::memory_order_release);
            if (!handle || resumed) {
                return;
            }
            resumed = true;
            ready = handle;
        }
        resumeHandle(ready, loop);
    }

    void complete(std::exception_ptr e) {
        std::coroutine_handle<> ready;
        {
            std::lock_guard<std::mutex> lock(mtx);
            value.emplace();
            error = e;
            completed.store(true, std::memory_order_release);
            if (!handle || resumed) {
                return;
            }
            resumed = true;
            ready = handle;
        }
        resumeHandle(ready, loop);
    }

    void start(const std::shared_ptr<AsyncOpState>& self, std::coroutine_handle<> h,
               EventLoop* eventLoop) {
        bool doSubmit = false;
        std::function<void(Done)> fn;
        std::coroutine_handle<> ready;
        {
            std::lock_guard<std::mutex> lock(mtx);
            handle = h;
            loop = eventLoop;
            doSubmit = !submitted;
            submitted = true;
            if (doSubmit) {
                fn = std::move(submit);
            }
            // double-check：提交可能同步完成。
            if (completed.load(std::memory_order_acquire) && !resumed) {
                resumed = true;
                ready = h;
            }
        }
        if (doSubmit && fn) {
            Done done = [self](auto&&... args) {
                self->complete(std::forward<decltype(args)>(args)...);
            };
            fn(std::move(done));
        }
        if (ready) {
            resumeHandle(ready, loop);
        }
    }

    static void resumeHandle(std::coroutine_handle<> h, EventLoop* eventLoop) {
        if (!h) {
            return;
        }
        if (eventLoop && eventLoop->running()) {
            eventLoop->enqueue(h);
        } else {
            h.resume();
        }
    }
};

}  // namespace detail

// 把回调式异步操作适配为 awaitable。submit 在 await_suspend 中才开始，
// 且先注册协程句柄再提交，避免"完成先于挂起"的竞态。
template <class T>
class AsyncOp {
public:
    template <class F>
    explicit AsyncOp(F&& submit, EventLoop* loop = nullptr)
        : loop_(detail::resolveLoop(loop)),
          state_(std::make_shared<detail::AsyncOpState<T>>()) {
        state_->submit = std::forward<F>(submit);
    }

    bool await_ready() const noexcept {
        return state_->completed.load(std::memory_order_acquire);
    }

    void await_suspend(std::coroutine_handle<> h) {
        state_->start(state_, h, loop_);
    }

    T await_resume() {
        if (state_->error) {
            std::rethrow_exception(state_->error);
        }
        if constexpr (std::is_void_v<T>) {
            return;
        } else {
            return std::move(*state_->value);
        }
    }

private:
    EventLoop* loop_;
    std::shared_ptr<detail::AsyncOpState<T>> state_;
};

}  // namespace coroio
