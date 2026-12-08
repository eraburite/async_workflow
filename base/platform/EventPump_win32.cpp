#include "base/IEventPump.h"

#if defined(_WIN32)

#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <windows.h>

#include <memory>
#include <mutex>

namespace tpbase {
namespace {

class EventPumpWin32 final : public IEventPump {
public:
    bool open() override {
        std::lock_guard<std::mutex> lock(m_mtx);
        if (m_open) {
            return true;
        }
        // 第二个参数 FALSE = auto-reset：多次 SetEvent 允许被一次等待合并消费。
        HANDLE handle = ::CreateEventW(nullptr, FALSE, FALSE, nullptr);
        if (handle == nullptr) {
            return false;
        }
        m_handle = handle;
        // 句柄就绪后才发布 open：并发 wake/wait 不会看到半初始化状态。
        m_open = true;
        return true;
    }

    void close() override {
        std::lock_guard<std::mutex> lock(m_mtx);
        if (!m_open) {
            return;
        }
        m_open = false;
        ::CloseHandle(m_handle);
        m_handle = nullptr;
    }

    void wake() override {
        std::lock_guard<std::mutex> lock(m_mtx);
        if (m_open) {
            ::SetEvent(m_handle);
        }
    }

    bool wait(int timeoutMs) override {
        HANDLE handle;
        {
            std::lock_guard<std::mutex> lock(m_mtx);
            if (!m_open) {
                return false;
            }
            // 取快照后释放锁再阻塞；close 只由反应堆线程在等待循环结束后调用。
            handle = m_handle;
        }
        const DWORD timeout = timeoutMs < 0 ? INFINITE : static_cast<DWORD>(timeoutMs);
        return ::WaitForSingleObject(handle, timeout) == WAIT_OBJECT_0;
    }

    ~EventPumpWin32() override { close(); }

private:
    std::mutex m_mtx;
    bool       m_open = false;  // 受 m_mtx 保护；句柄就绪后才置位
    HANDLE     m_handle = nullptr;
};

}  // namespace

std::shared_ptr<IEventPump> createEventPump() {
    return std::make_shared<EventPumpWin32>();
}

}  // namespace tpbase

#else

namespace tpbase {
std::shared_ptr<IEventPump> createEventPump() { return nullptr; }
}  // namespace tpbase

#endif
