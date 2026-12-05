#pragma once

#include <atomic>
#include <chrono>
#include <exception>
#include <functional>
#include <memory>
#include <stdexcept>
#include <type_traits>
#include <utility>

#include "threadpool/detail/TPriority.h"

namespace tpdetail {

class TaskCancelledException : public std::runtime_error {
public:
    TaskCancelledException() : std::runtime_error("task cancelled") {}
};

enum class MyTaskState {
    ePending,
    eRunning,
    eCompleted,
    eCancelled,
    eFailed
};

// 任务最终载体：状态机全部用 CAS；异常经异常处理回调隔离，不外泄到线程。
class MyTask {
public:
    using Ptr = std::shared_ptr<MyTask>;
    using Callable = std::function<bool(MyTask*)>;
    using ExceptionHandler = std::function<void(std::exception_ptr)>;
    using Clock = std::chrono::steady_clock;

    MyTask(Callable callable = nullptr, ExceptionHandler handler = nullptr, int priority = 0,
           Clock::time_point deadline = Clock::time_point::max())
        : m_callable(std::move(callable)),
          m_exceptionHandler(std::move(handler)),
          m_priority(std::make_unique<TPriority>(priority, deadline)),
          m_priorityValue(priority),
          m_deadline(deadline),
          m_enqueueTime(Clock::now()) {}

    // 便利重载：无参 callable（返回 bool 或 void 均可）。
    template <class F, class = std::enable_if_t<std::is_invocable_v<F>>>
    MyTask(F&& callable, ExceptionHandler handler = nullptr, int priority = 0,
           Clock::time_point deadline = Clock::time_point::max())
        : MyTask([fn = std::decay_t<F>(std::forward<F>(callable))](MyTask*) {
                     if constexpr (std::is_void_v<std::invoke_result_t<F>>) {
                         fn();
                         return true;
                     } else {
                         return static_cast<bool>(fn());
                     }
                 },
                 std::move(handler), priority, deadline) {}

    MyTask(const MyTask&) = delete;
    MyTask& operator=(const MyTask&) = delete;

    // 返回 false 表示任务未被执行（已取消）或执行失败。
    bool Execute() {
        MyTaskState expected = MyTaskState::ePending;
        if (!m_state.compare_exchange_strong(expected, MyTaskState::eRunning)) {
            return false;
        }
        MyTask* previous = t_currentTask;
        t_currentTask = this;
        bool ok = false;
        try {
            ok = m_callable ? m_callable(this) : true;
        } catch (...) {
            SafeNotify(std::current_exception());
            m_state.store(MyTaskState::eFailed);
            t_currentTask = previous;
            return false;
        }
        t_currentTask = previous;
        if (!ok) {
            m_state.store(MyTaskState::eCancelled);
            SafeNotify(std::make_exception_ptr(TaskCancelledException()));
            return false;
        }
        if (!SetCompleted()) {
            SafeNotify(std::make_exception_ptr(TaskCancelledException()));
            return false;
        }
        return true;
    }

    bool Cancel() {
        MyTaskState state = m_state.load();
        while (state != MyTaskState::eCancelled && state != MyTaskState::eCompleted &&
               state != MyTaskState::eFailed) {
            if (m_state.compare_exchange_weak(state, MyTaskState::eCancelled)) {
                return true;
            }
        }
        return false;
    }

    bool SetCompleted() {
        MyTaskState expected = MyTaskState::eRunning;
        return m_state.compare_exchange_strong(expected, MyTaskState::eCompleted);
    }

    MyTaskState State() const { return m_state.load(); }
    bool IsCancelled() const { return State() == MyTaskState::eCancelled; }
    bool IsPending() const { return State() == MyTaskState::ePending; }

    int Priority() const { return m_priorityValue; }
    void SetPriority(int value) {
        m_priorityValue = value;
        if (m_priority) m_priority->setValue(value);
    }
    Clock::time_point Deadline() const { return m_deadline; }
    void SetDeadline(Clock::time_point deadline) {
        m_deadline = deadline;
        if (m_priority) m_priority->setDeadline(deadline);
    }

    Clock::time_point EnqueueTime() const { return m_enqueueTime; }
    void SetEnqueueTime(Clock::time_point time) { m_enqueueTime = time; }

    const ExceptionHandler& Handler() const { return m_exceptionHandler; }
    void SetHandler(ExceptionHandler handler) { m_exceptionHandler = std::move(handler); }
    TPriority* PriorityObject() const { return m_priority.get(); }

    // 严格弱序：数值小的优先级"更小"= 更高；相同优先级则截止早的更小。
    bool operator<(const MyTask& other) const {
        if (m_priorityValue != other.m_priorityValue) {
            return m_priorityValue < other.m_priorityValue;
        }
        if (m_deadline != other.m_deadline) {
            return m_deadline > other.m_deadline;
        }
        return this < &other;
    }
    bool operator>(const MyTask& other) const { return other < *this; }

    static bool IsCurrentTaskCancelled() {
        return t_currentTask != nullptr && t_currentTask->IsCancelled();
    }

    static bool CancelCurrentTask() {
        return t_currentTask != nullptr && t_currentTask->Cancel();
    }

    // 丢弃/关停时对未执行的任务通知调用方，避免 future 永久阻塞。
    static void CancelAndNotify(const Ptr& task, std::exception_ptr error = nullptr) {
        if (!task) return;
        task->Cancel();
        task->SafeNotify(error ? error : std::make_exception_ptr(TaskCancelledException()));
    }

private:
    void SafeNotify(std::exception_ptr error) const {
        if (!m_exceptionHandler) return;
        try {
            m_exceptionHandler(error);
        } catch (...) {
            // promise 可能已被满足；异常必须吞掉。
        }
    }

    inline static thread_local MyTask* t_currentTask = nullptr;

    Callable          m_callable;
    ExceptionHandler  m_exceptionHandler;
    std::unique_ptr<TPriority> m_priority;
    int               m_priorityValue;
    Clock::time_point m_deadline;
    Clock::time_point m_enqueueTime;
    std::atomic<MyTaskState> m_state{MyTaskState::ePending};
};

}  // namespace tpdetail

using TaskCancelledException = tpdetail::TaskCancelledException;
