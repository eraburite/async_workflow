#include "base/IEventPump.h"

#if defined(_WIN32)

#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <windows.h>

#include <atomic>
#include <memory>

namespace tpbase {
namespace {

class EventPumpWin32 final : public IEventPump {
public:
    bool open() override {
        if (m_open.exchange(true)) {
            return true;
        }
        // 第二个参数 FALSE = auto-reset：多次 SetEvent 允许被一次等待合并消费。
        m_handle = ::CreateEventW(nullptr, FALSE, FALSE, nullptr);
        if (m_handle == nullptr) {
            m_open.store(false);
            return false;
        }
        return true;
    }

    void close() override {
        if (!m_open.exchange(false)) {
            return;
        }
        ::CloseHandle(m_handle);
        m_handle = nullptr;
    }

    void wake() override {
        if (m_open.load()) {
            ::SetEvent(m_handle);
        }
    }

    bool wait(int timeoutMs) override {
        if (!m_open.load()) {
            return false;
        }
        const DWORD timeout = timeoutMs < 0 ? INFINITE : static_cast<DWORD>(timeoutMs);
        return ::WaitForSingleObject(m_handle, timeout) == WAIT_OBJECT_0;
    }

    ~EventPumpWin32() override { close(); }

private:
    std::atomic<bool> m_open{false};
    HANDLE            m_handle = nullptr;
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
