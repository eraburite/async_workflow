#include "base/IEventPump.h"

#if defined(__linux__)

#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <unistd.h>

#include <cerrno>
#include <cstdint>
#include <memory>
#include <mutex>

namespace tpbase {
namespace {

class EventPumpEpoll final : public IEventPump {
public:
    bool open() override {
        std::lock_guard<std::mutex> lock(m_mtx);
        if (m_open) {
            return true;
        }
        const int eventFd = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
        if (eventFd < 0) {
            return false;
        }
        const int epollFd = ::epoll_create1(EPOLL_CLOEXEC);
        if (epollFd < 0) {
            ::close(eventFd);
            return false;
        }
        epoll_event event{};
        event.events  = EPOLLIN | EPOLLET;
        event.data.fd = eventFd;
        if (::epoll_ctl(epollFd, EPOLL_CTL_ADD, eventFd, &event) != 0) {
            ::close(epollFd);
            ::close(eventFd);
            return false;
        }
        m_eventFd = eventFd;
        m_epollFd = epollFd;
        // 资源全部就绪后才发布 open：并发 wake/wait 不会看到半初始化状态。
        m_open = true;
        return true;
    }

    void close() override {
        std::lock_guard<std::mutex> lock(m_mtx);
        if (!m_open) {
            return;
        }
        m_open = false;
        epoll_event event{};
        ::epoll_ctl(m_epollFd, EPOLL_CTL_DEL, m_eventFd, &event);
        ::close(m_epollFd);
        ::close(m_eventFd);
        m_epollFd = -1;
        m_eventFd = -1;
    }

    void wake() override {
        std::lock_guard<std::mutex> lock(m_mtx);
        if (!m_open) {
            return;
        }
        const uint64_t one = 1;
        ssize_t written;
        do {
            written = ::write(m_eventFd, &one, sizeof(one));
        } while (written < 0 && errno == EINTR);
    }

    bool wait(int timeoutMs) override {
        int epollFd;
        int eventFd;
        {
            std::lock_guard<std::mutex> lock(m_mtx);
            if (!m_open) {
                return false;
            }
            // 取快照后释放锁再阻塞；close 只由反应堆线程在等待循环结束后调用。
            epollFd = m_epollFd;
            eventFd = m_eventFd;
        }
        epoll_event event{};
        int ready;
        do {
            ready = ::epoll_wait(epollFd, &event, 1, timeoutMs < 0 ? -1 : timeoutMs);
        } while (ready < 0 && errno == EINTR);
        if (ready <= 0) {
            return false;
        }
        // EPOLLET：必须 drain 到 EAGAIN，否则后续 wake 不再触发。
        uint64_t counter = 0;
        while (::read(eventFd, &counter, sizeof(counter)) == static_cast<ssize_t>(sizeof(counter))) {
        }
        return true;
    }

    ~EventPumpEpoll() override { close(); }

private:
    std::mutex m_mtx;
    bool       m_open = false;  // 受 m_mtx 保护；资源就绪后才置位
    int        m_epollFd = -1;
    int        m_eventFd = -1;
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
