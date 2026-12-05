#pragma once

#include <chrono>
#include <cstdint>
#include <exception>
#include <future>
#include <memory>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

#include "dagflow/ParamStore.h"
#include "dagflow/TaskInterceptor.h"
#include "dagflow/detail/RunControl.h"
#include "dagflow/detail/RunCounters.h"
#include "threadpool/ThreadPool.h"

namespace dagflow {

// 单次执行的统一上下文。仅 5 个成员（3 裸指针 + 2 shared_ptr），可按值
// 拷贝进脱离调度栈的后台闭包（超时收尾、SomeTask、Dynamic 取消回调）。
class RunContext {
public:
    RunContext() = default;

    RunContext(ThreadPool& pool, ParamStore& params,
               std::shared_ptr<detail::RunCounters> counters,
               std::shared_ptr<detail::RunControl> control,
               const std::vector<TaskInterceptor>* interceptors)
        : m_pool(&pool),
          m_params(&params),
          m_counters(std::move(counters)),
          m_control(std::move(control)),
          m_interceptors(interceptors) {}

    template <class T>
    T* param(const std::string& name) const {
        return m_params == nullptr ? nullptr : m_params->find<T>(name);
    }

    // 脱离调度栈的工作：顶层走线程池，组内走专用线程（避免单线程池自我饥饿）。
    template <class F>
    auto submitAsync(F&& f) const -> std::future<std::invoke_result_t<std::decay_t<F>>> {
        if (m_nested) {
            return submitDetached(std::forward<F>(f));
        }
        return m_pool->SubmitJob(std::string("dag_async"), 0, std::chrono::milliseconds{0},
                                 std::forward<F>(f));
    }

    // 用独立线程运行 f 并通过 future 取回结果（future 析构不阻塞）。
    template <class F>
    static auto submitDetached(F&& f) -> std::future<std::invoke_result_t<std::decay_t<F>>> {
        using Result = std::invoke_result_t<std::decay_t<F>>;
        auto promise = std::make_shared<std::promise<Result>>();
        std::future<Result> future = promise->get_future();
        std::thread([fn = std::decay_t<F>(std::forward<F>(f)), promise]() mutable {
            try {
                if constexpr (std::is_void_v<Result>) {
                    fn();
                    promise->set_value();
                } else {
                    promise->set_value(fn());
                }
            } catch (...) {
                promise->set_exception(std::current_exception());
            }
        }).detach();
        return future;
    }

    // 任务体内部产生的嵌套派发标记：由 executeTask 自动设置。
    RunContext withNested() const {
        RunContext copy = *this;
        copy.m_nested = true;
        return copy;
    }
    bool isNested() const { return m_nested; }

    // 计时包装：started++ → 执行 → 微秒耗时累计；异常原样重抛，由 executeTask 兜底。
    template <class F>
    auto timed(F&& f) const -> std::invoke_result_t<std::decay_t<F>> {
        using Result = std::invoke_result_t<std::decay_t<F>>;
        m_counters->markStarted();
        const auto begin = std::chrono::steady_clock::now();
        if constexpr (std::is_void_v<Result>) {
            try {
                f();
            } catch (...) {
                m_counters->accumulate(elapsedUs(begin), false);
                throw;
            }
            m_counters->accumulate(elapsedUs(begin), true);
        } else {
            try {
                Result result = f();
                m_counters->accumulate(elapsedUs(begin), true);
                return result;
            } catch (...) {
                m_counters->accumulate(elapsedUs(begin), false);
                throw;
            }
        }
    }

    bool cancelled() const {
        return m_control == nullptr ? false : m_control->cancelled();
    }

    ThreadPool& pool() const { return *m_pool; }
    ParamStore& params() const { return *m_params; }
    const std::shared_ptr<detail::RunCounters>& counters() const { return m_counters; }
    const std::shared_ptr<detail::RunControl>& control() const { return m_control; }
    const std::vector<TaskInterceptor>* interceptors() const { return m_interceptors; }

private:
    static int64_t elapsedUs(std::chrono::steady_clock::time_point begin) {
        return std::chrono::duration_cast<std::chrono::microseconds>(
                   std::chrono::steady_clock::now() - begin)
            .count();
    }

    ThreadPool* m_pool = nullptr;
    ParamStore* m_params = nullptr;
    std::shared_ptr<detail::RunCounters> m_counters;
    std::shared_ptr<detail::RunControl> m_control;
    const std::vector<TaskInterceptor>* m_interceptors = nullptr;
    bool m_nested = false;
};

}  // namespace dagflow
