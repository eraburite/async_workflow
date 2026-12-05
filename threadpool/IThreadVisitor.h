#pragma once

#include <cstddef>

#include "base/ThreadAffinity.h"

// 线程启动/退出时可定制亲和性与优先级；默认空实现便于只覆写一侧。
class IThreadVisitor {
public:
    virtual ~IThreadVisitor() = default;
    virtual void VisitorStableThread(std::size_t index, tpaffinity::NativeHandle handle) {
        (void)handle;
        VisitorStableThread(index);
    }
    virtual void VisitorVariableThread(std::size_t index, tpaffinity::NativeHandle handle) {
        (void)handle;
        VisitorVariableThread(index);
    }
    virtual void VisitorStableThread(std::size_t) {}
    virtual void VisitorVariableThread(std::size_t) {}
};
