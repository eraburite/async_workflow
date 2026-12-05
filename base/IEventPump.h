#pragma once

#include <memory>

namespace tpbase {

// 最小事件唤醒接缝：阻塞等待一次唤醒 + 线程安全唤醒。
// 多次 wake() 允许被一次 wait() 合并消费。
class IEventPump {
public:
    virtual ~IEventPump() = default;

    virtual bool open() = 0;
    virtual void close() = 0;
    virtual void wake() = 0;

    // timeoutMs < 0 无限等待；返回 true 表示被唤醒，false 表示超时或已关闭。
    virtual bool wait(int timeoutMs = -1) = 0;
};

// 由 platform/EventPump_epoll.cpp 或 platform/EventPump_win32.cpp 定义。
std::shared_ptr<IEventPump> createEventPump();

}  // namespace tpbase
