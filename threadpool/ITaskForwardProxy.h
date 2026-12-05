#pragma once

#include <exception>

#include "threadpool/detail/MyTask.h"

// 任务执行结果/异常向 promise 转发的接缝。
class ITaskForwardProxy {
public:
    virtual ~ITaskForwardProxy() = default;

    // 返回 false 表示任务被取消，调用方 future 侧应收到取消异常。
    virtual bool dispatchExecute(tpdetail::MyTask* task) = 0;
    virtual void dispatchException(std::exception_ptr error) = 0;
};
