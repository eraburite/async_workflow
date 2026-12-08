#pragma once

#include <chrono>
#include <cstddef>
#include <exception>
#include <functional>
#include <future>
#include <memory>
#include <ostream>
#include <string>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

#include "threadpool/ITaskForwardProxy.h"
#include "threadpool/IThreadVisitor.h"
#include "threadpool/ThreadPoolConfig.h"
#include "threadpool/WorkerSnapshot.h"
#include "threadpool/detail/MyTask.h"

namespace threadpool_detail {

// 绑定 promise 的任务代理：异常由 MyTask 捕获后经 dispatchException 注入 future。
template <class R, class Fn>
class TaskProxy final : public ITaskForwardProxy {
public:
    explicit TaskProxy(Fn fn) : m_fn(std::move(fn)) {}

    std::future<R> GetFuture() { return m_promise.get_future(); }

    bool dispatchExecute(tpdetail::MyTask*) override {
        if constexpr (std::is_void_v<R>) {
            m_fn();
            if (tpdetail::MyTask::IsCurrentTaskCancelled()) return false;
            m_promise.set_value();
        } else {
            R value = m_fn();
            if (tpdetail::MyTask::IsCurrentTaskCancelled()) return false;
            m_promise.set_value(value);
        }
        return true;
    }

    void dispatchException(std::exception_ptr error) override {
        try {
            m_promise.set_exception(error);
        } catch (...) {
            // 任务在取消前已满足 promise：忽略重复设置。
        }
    }

private:
    std::promise<R> m_promise;
    Fn              m_fn;
};

}  // namespace threadpool_detail

class ThreadPool {
public:
    explicit ThreadPool(ThreadPoolConfig cfg = {});
    ThreadPool(ThreadPoolConfig cfg, std::function<void()> onThreadStart,
               std::function<void()> onThreadStop = {});
    ~ThreadPool();

    ThreadPool(const ThreadPool&) = delete;
    ThreadPool& operator=(const ThreadPool&) = delete;
    ThreadPool(ThreadPool&&) = delete;
    ThreadPool& operator=(ThreadPool&&) = delete;

    template <class F, class... Args>
    auto SubmitJob(F&& f, Args&&... args) -> std::future<std::invoke_result_t<F, Args...>>;

    template <class F>
    auto SubmitJob(const std::string& routingKey, int priority, std::chrono::milliseconds timeout, F&& f)
        -> std::future<std::invoke_result_t<F>>;

    template <class F, class... Args>
    auto SubmitJob(const std::string& routingKey, int priority, std::chrono::milliseconds timeout,
                   F&& f, Args&&... args) -> std::future<std::invoke_result_t<F, Args...>>;

    template <class F>
    auto SubmitJob(const char* routingKey, int priority, std::chrono::milliseconds timeout, F&& f)
        -> std::future<std::invoke_result_t<F>> {
        return SubmitJob(std::string(routingKey), priority, timeout, std::forward<F>(f));
    }

    template <class F, class... Args>
    auto SubmitJob(const char* routingKey, int priority, std::chrono::milliseconds timeout,
                   F&& f, Args&&... args) -> std::future<std::invoke_result_t<F, Args...>> {
        return SubmitJob(std::string(routingKey), priority, timeout, std::forward<F>(f),
                         std::forward<Args>(args)...);
    }

    void Flush();
    void Shutdown();
    void Shutdown(ThreadPoolShutdownMode mode);
    void ForeachThread(const std::function<void(std::size_t)>& visitor);
    void ForeachThread(const std::function<void(std::size_t, tpaffinity::NativeHandle)>& visitor);
    void ForeachThread(IThreadVisitor& visitor);
    ThreadPoolStatistics GetStatistics() const;
    void SetStatisticsCallback(std::function<void(const ThreadPoolStatistics&)> callback);

    // 维测：worker 状态快照（含监控线程，若启用）。见 CHANGELOG §5。
    std::vector<WorkerSnapshot> ThreadStates() const;
    void DumpThreadStates(std::ostream& os) const;
    void LogThreadStates(const char* reason = nullptr) const;

    static bool IsCurrentTaskCancelled() { return tpdetail::MyTask::IsCurrentTaskCancelled(); }
    static bool CancelCurrentTask() { return tpdetail::MyTask::CancelCurrentTask(); }

private:
    // Impl 的完整定义与全部实现细节只在 ThreadPool.cpp 中，公开头不暴露其成员布局。
    class Impl;

    // 非模板转发点：让模板提交路径无需看到 Impl 的完整定义。
    void EnqueueTask(std::function<bool(tpdetail::MyTask*)> callable,
                     tpdetail::MyTask::ExceptionHandler handler,
                     const std::string& routingKey, int priority,
                     std::chrono::milliseconds timeout);

    template <class R, class Fn>
    std::future<R> SubmitImpl(Fn fn, const std::string& key, int priority,
                              std::chrono::milliseconds timeout) {
        auto proxy = std::make_shared<threadpool_detail::TaskProxy<R, Fn>>(std::move(fn));
        tpdetail::MyTask::ExceptionHandler handler = [proxy](std::exception_ptr error) {
            proxy->dispatchException(error);
        };
        auto callable = [proxy](tpdetail::MyTask* task) { return proxy->dispatchExecute(task); };
        EnqueueTask(std::move(callable), std::move(handler), key, priority, timeout);
        return proxy->GetFuture();
    }

    std::unique_ptr<Impl> m_Impl;
};

template <class F, class... Args>
auto ThreadPool::SubmitJob(F&& f, Args&&... args) -> std::future<std::invoke_result_t<F, Args...>> {
    using ReturnType = std::invoke_result_t<F, Args...>;
    auto bound = [fn = std::decay_t<F>(std::forward<F>(f)),
                  tuple = std::make_tuple(std::forward<Args>(args)...)]() mutable -> ReturnType {
        return std::apply(fn, tuple);
    };
    return SubmitImpl<ReturnType>(std::move(bound), std::string(), 0, std::chrono::milliseconds(0));
}

template <class F>
auto ThreadPool::SubmitJob(const std::string& routingKey, int priority, std::chrono::milliseconds timeout,
                           F&& f) -> std::future<std::invoke_result_t<F>> {
    using ReturnType = std::invoke_result_t<F>;
    auto bound = [fn = std::decay_t<F>(std::forward<F>(f))]() mutable -> ReturnType {
        return std::invoke(fn);
    };
    return SubmitImpl<ReturnType>(std::move(bound), routingKey, priority, timeout);
}

template <class F, class... Args>
auto ThreadPool::SubmitJob(const std::string& routingKey, int priority, std::chrono::milliseconds timeout,
                           F&& f, Args&&... args) -> std::future<std::invoke_result_t<F, Args...>> {
    using ReturnType = std::invoke_result_t<F, Args...>;
    auto bound = [fn = std::decay_t<F>(std::forward<F>(f)),
                  tuple = std::make_tuple(std::forward<Args>(args)...)]() mutable -> ReturnType {
        return std::apply(fn, tuple);
    };
    return SubmitImpl<ReturnType>(std::move(bound), routingKey, priority, timeout);
}
