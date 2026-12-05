#include "base/IEventPump.h"

#if defined(__linux__)

#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <cstdint>
#include <memory>

namespace tpbase {
namespace {

class EventPumpEpoll final : public IEventPump {
public:
    bool open() override {
        if (m_open.exchange(true)) {
            return true;
        }
        m_eventFd = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
        if (m_eventFd < 0) {
            m_open.store(false);
            return false;
        }
        m_epollFd = ::epoll_create1(EPOLL_CLOEXEC);
        if (m_epollFd < 0) {
            ::close(m_eventFd);
            m_eventFd = -1;
            m_open.store(false);
            return false;
        }
        epoll_event event{};
        event.events  = EPOLLIN | EPOLLET;
        event.data.fd = m_eventFd;
        if (::epoll_ctl(m_epollFd, EPOLL_CTL_ADD, m_eventFd, &event) != 0) {
            ::close(m_epollFd);
            ::close(m_eventFd);
            m_epollFd = -1;
            m_eventFd = -1;
            m_open.store(false);
            return false;
        }
        return true;
    }

    void close() override {
        if (!m_open.exchange(false)) {
            return;
        }
        epoll_event event{};
        ::epoll_ctl(m_epollFd, EPOLL_CTL_DEL, m_eventFd, &event);
        ::close(m_epollFd);
        ::close(m_eventFd);
        m_epollFd = -1;
        m_eventFd = -1;
    }

    void wake() override {
        if (!m_open.load()) {
            return;
        }
        const uint64_t one = 1;
        ssize_t written;
        do {
            written = ::write(m_eventFd, &one, sizeof(one));
        } while (written < 0 && errno == EINTR);
    }

    bool wait(int timeoutMs) override {
        if (!m_open.load()) {
            return false;
        }
        epoll_event event{};
        int ready;
        do {
            ready = ::epoll_wait(m_epollFd, &event, 1, timeoutMs < 0 ? -1 : timeoutMs);
        } while (ready < 0 && errno == EINTR);
        if (ready <= 0) {
            return false;
        }
        // EPOLLET：必须 drain 到 EAGAIN，否则后续 wake 不再触发。
        uint64_t counter = 0;
        while (::read(m_eventFd, &counter, sizeof(counter)) == static_cast<ssize_t>(sizeof(counter))) {
        }
        return true;
    }

    ~EventPumpEpoll() override { close(); }

private:
    std::atomic<bool> m_open{false};
    int               m_epollFd = -1;
    int               m_eventFd = -1;
};

}  // namespace

std::shared_ptr<IEventPump> createEventPump() {
    return std::make_shared<EventPumpEpoll>();
}

}  // namespace tpbase

#else

namespace tpbase {
std::shared_ptr<IEventPump> createEventPump() { return nullptr; }
}  // namespace tpbase

#endif
