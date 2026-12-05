#pragma once

#include <functional>
#include <optional>
#include <utility>

#include "base/Log.h"

template <class F>
class Guard {
public:
    explicit Guard(F fn) : m_fn(std::move(fn)) {}
    Guard(const Guard&) = delete;
    Guard& operator=(const Guard&) = delete;

    Guard(Guard&& other) noexcept : m_fn(std::move(other.m_fn)) {
        other.dismiss();
    }
    Guard& operator=(Guard&& other) noexcept {
        if (this != &other) {
            dismiss();
            m_fn = std::move(other.m_fn);
            other.dismiss();
        }
        return *this;
    }

    ~Guard() {
        if (!m_fn) {
            return;
        }
        // 析构隐式 noexcept：回调异常必须吞掉，否则 std::terminate。
        try {
            (*m_fn)();
        } catch (...) {
            LOGE("Base", "LifetimeGuard callback threw an exception");
        }
        m_fn.reset();
    }

    void dismiss() { m_fn.reset(); }
    explicit operator bool() const { return m_fn.has_value(); }

private:
    std::optional<F> m_fn;
};

template <class F>
auto make_guard(F&& fn) -> Guard<std::decay_t<F>> {
    return Guard<std::decay_t<F>>(std::forward<F>(fn));
}
