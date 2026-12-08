#include "threadpool/detail/LivedThreadBase.h"

#include "base/Log.h"

LivedThreadBase::~LivedThreadBase() {
    RequestStop();
    Join();
}

void LivedThreadBase::Setup(std::function<void()> body) {
    m_body = std::move(body);
    m_thread = std::thread([this] { Run(); });
}

void LivedThreadBase::Run() {
    m_probe.SetActivity(WorkerActivity::eInit);
    ThreadStatus expected = ThreadStatus::eInit;
    if (!m_status.compare_exchange_strong(expected, ThreadStatus::eRunning)) {
        // 启动前已收到停止信号：不要覆盖成 eRunning。
        if (m_status.load() == ThreadStatus::eStopping) {
            m_status.store(ThreadStatus::eStopped);
        }
        m_probe.SetActivity(WorkerActivity::eExit);
        return;
    }
    try {
        if (m_body) {
            m_body();
        }
    } catch (...) {
        LOGE("ThreadPool", "worker thread %s threw an uncaught exception", m_name.c_str());
    }
    m_status.store(ThreadStatus::eStopped);
    m_probe.SetActivity(WorkerActivity::eExit);
}

void LivedThreadBase::RequestStop() {
    ThreadStatus state = m_status.load();
    while (state == ThreadStatus::eInit || state == ThreadStatus::eRunning) {
        if (m_status.compare_exchange_weak(state, ThreadStatus::eStopping)) {
            return;
        }
    }
}

void LivedThreadBase::Join() {
    if (m_thread.joinable()) {
        m_thread.join();
    }
}
