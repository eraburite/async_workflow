#include "coroio/EventLoop.h"

#include <utility>

namespace coroio {

namespace {
thread_local EventLoop* t_currentLoop = nullptr;
}

EventLoop& EventLoop::instance() {
    static EventLoop loop;
    return loop;
}

EventLoop* EventLoop::current() noexcept { return t_currentLoop; }

EventLoop::EventLoop() : pump_(tpbase::createEventPump()) {}

EventLoop::~EventLoop() {
    stop();
}

void EventLoop::enqueue(std::coroutine_handle<> h) {
    if (!h) {
        return;
    }
    {
        std::lock_guard<std::mutex> lock(mtx_);
        queue_.push_back(h);
    }
    wake();
}

void EventLoop::wake() {
    std::shared_ptr<tpbase::IEventPump> pump;
    {
        std::lock_guard<std::mutex> lock(mtx_);
        pump = pump_;
    }
    if (pump) {
        pump->wake();
    } else {
        // 事件泵不可用时退回条件变量，保证 wake 不会丢失。
        cv_.notify_all();
    }
}

void EventLoop::stop() {
    running_.store(false, std::memory_order_release);
    wake();
}

void EventLoop::resumeBatch(std::deque<std::coroutine_handle<>>& batch) {
    while (!batch.empty()) {
        std::coroutine_handle<> h = batch.front();
        batch.pop_front();
        if (!h) {
            continue;
        }
        resumedCount_.fetch_add(1, std::memory_order_relaxed);
        h.resume();
    }
}

void EventLoop::run() {
    if (started_.exchange(true, std::memory_order_acq_rel)) {
        return;  // 已有反应堆线程
    }
    struct ExitGuard {
        EventLoop* self;
        EventLoop* previous;
        ~ExitGuard() {
            self->running_.store(false, std::memory_order_release);
            self->started_.store(false, std::memory_order_release);
            t_currentLoop = previous;
        }
    } exitGuard{this, t_currentLoop};
    t_currentLoop = this;

    {
        std::lock_guard<std::mutex> lock(mtx_);
        reactorId_ = std::this_thread::get_id();
    }
    std::shared_ptr<tpbase::IEventPump> activePump;
    {
        std::lock_guard<std::mutex> lock(mtx_);
        activePump = pump_;
    }
    if (!activePump || !activePump->open()) {
        std::lock_guard<std::mutex> lock(mtx_);
        pump_.reset();
        activePump.reset();
    }

    // running_ 严格表示"事件泵已就绪、可安全 enqueue/wake"。
    // 必须在 open() 之后发布：否则 EventLoopGroup::start()/ReactorScope 以 running()
    // 作为提交就绪信号时，提交线程的 wake() 会与泵初始化并发（见 CHANGELOG §3）。
    running_.store(true, std::memory_order_release);

    std::deque<std::coroutine_handle<>> batch;
    for (;;) {
        if (activePump) {
            activePump->wait(100);
        } else {
            std::unique_lock<std::mutex> lock(mtx_);
            cv_.wait_for(lock, std::chrono::milliseconds(100));
        }

        {
            std::lock_guard<std::mutex> lock(mtx_);
            batch.swap(queue_);
        }
        resumeBatch(batch);

        // stop() 后仍排空已入队的续延，避免"post 成功但循环已退出"的悬空。
        if (!running_.load(std::memory_order_acquire)) {
            {
                std::lock_guard<std::mutex> lock(mtx_);
                batch.swap(queue_);
            }
            if (batch.empty()) {
                break;
            }
            resumeBatch(batch);
        }
    }

    if (activePump) {
        activePump->close();
    }
}

}  // namespace coroio
