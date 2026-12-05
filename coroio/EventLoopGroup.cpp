#include "coroio/EventLoopGroup.h"

#include <chrono>
#include <functional>
#include <future>
#include <stdexcept>
#include <utility>

namespace coroio {

EventLoopGroup::EventLoopGroup(std::size_t shardCount) {
    if (shardCount == 0) {
        throw std::invalid_argument("coroio: EventLoopGroup needs at least one shard");
    }
    loops_.reserve(shardCount);
    for (std::size_t i = 0; i < shardCount; ++i) {
        loops_.push_back(std::make_unique<EventLoop>());
    }
}

EventLoopGroup::~EventLoopGroup() { stop(); }

void EventLoopGroup::start() {
    std::lock_guard<std::mutex> lock(mtx_);
    if (running_.load(std::memory_order_acquire)) {
        return;
    }
    if (!threads_.empty()) {
        throw std::logic_error("coroio: EventLoopGroup cannot restart after stop");
    }

    threads_.reserve(loops_.size());
    for (auto& loop : loops_) {
        threads_.emplace_back([ptr = loop.get()] { ptr->run(); });
    }

    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
    for (const auto& loop : loops_) {
        while (!loop->running() && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    }
    bool allRunning = true;
    for (const auto& loop : loops_) {
        allRunning = allRunning && loop->running();
    }
    if (!allRunning) {
        running_.store(false, std::memory_order_release);
        for (auto& loop : loops_) {
            loop->stop();
        }
        for (auto& thread : threads_) {
            if (thread.joinable()) {
                thread.join();
            }
        }
        threads_.clear();
        throw std::runtime_error("coroio: failed to start all shard reactors");
    }
    running_.store(true, std::memory_order_release);
}

void EventLoopGroup::stop() {
    std::lock_guard<std::mutex> lock(mtx_);
    if (!running_.exchange(false, std::memory_order_acq_rel) && threads_.empty()) {
        return;
    }
    for (const auto& loop : loops_) {
        loop->stop();
    }
    for (auto& thread : threads_) {
        if (thread.joinable()) {
            thread.join();
        }
    }
    threads_.clear();
}

std::size_t EventLoopGroup::shardOf(std::string_view key) const noexcept {
    return std::hash<std::string_view>{}(key) % loops_.size();
}

std::size_t EventLoopGroup::shardOf(std::size_t index) const noexcept {
    return index % loops_.size();
}

EventLoop& EventLoopGroup::loop(std::size_t shard) const {
    if (shard >= loops_.size()) {
        throw std::out_of_range("coroio: shard index out of range");
    }
    return *loops_[shard];
}

EventLoop& EventLoopGroup::loopFor(std::string_view key) const { return loop(shardOf(key)); }

EventLoop& EventLoopGroup::loopFor(std::size_t index) const { return loop(shardOf(index)); }

void EventLoopGroup::enqueue(std::size_t shard, std::coroutine_handle<> handle) const {
    loop(shard).enqueue(handle);
}

void EventLoopGroup::enqueue(std::string_view key, std::coroutine_handle<> handle) const {
    loopFor(key).enqueue(handle);
}

std::vector<std::thread::id> EventLoopGroup::threadIds() const {
    std::vector<std::thread::id> ids;
    ids.reserve(loops_.size());
    for (const auto& loop : loops_) {
        ids.push_back(loop->threadId());
    }
    return ids;
}

std::vector<std::size_t> EventLoopGroup::resumedCounts() const noexcept {
    std::vector<std::size_t> counts;
    counts.reserve(loops_.size());
    for (const auto& loop : loops_) {
        counts.push_back(loop->resumedCount());
    }
    return counts;
}

}  // namespace coroio
