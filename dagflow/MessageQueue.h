#pragma once

#include <condition_variable>
#include <cstddef>
#include <memory>
#include <mutex>
#include <optional>
#include <queue>
#include <string>
#include <unordered_map>
#include <utility>

namespace dagflow {

// 无界线程安全消息队列：阻塞 pop / 非阻塞 tryPop。
template <class T>
class MessageQueue {
public:
    void push(T value) {
        {
            std::lock_guard<std::mutex> lock(m_mutex);
            m_queue.push(std::move(value));
        }
        m_cv.notify_one();
    }

    template <class... Args>
    void emplace(Args&&... args) {
        {
            std::lock_guard<std::mutex> lock(m_mutex);
            m_queue.emplace(std::forward<Args>(args)...);
        }
        m_cv.notify_one();
    }

    T pop() {
        std::unique_lock<std::mutex> lock(m_mutex);
        m_cv.wait(lock, [this]() { return !m_queue.empty(); });
        T value = std::move(m_queue.front());
        m_queue.pop();
        return value;
    }

    bool tryPop(T& out) {
        std::lock_guard<std::mutex> lock(m_mutex);
        if (m_queue.empty()) {
            return false;
        }
        out = std::move(m_queue.front());
        m_queue.pop();
        return true;
    }

    std::optional<T> tryPop() {
        std::lock_guard<std::mutex> lock(m_mutex);
        if (m_queue.empty()) {
            return std::nullopt;
        }
        std::optional<T> out(std::move(m_queue.front()));
        m_queue.pop();
        return out;
    }

    bool empty() const {
        std::lock_guard<std::mutex> lock(m_mutex);
        return m_queue.empty();
    }

    std::size_t size() const {
        std::lock_guard<std::mutex> lock(m_mutex);
        return m_queue.size();
    }

private:
    mutable std::mutex m_mutex;
    std::condition_variable m_cv;
    std::queue<T> m_queue;
};

// 按 (类型, 主题) 惰性单例的函数局部静态注册表。
template <class T>
std::shared_ptr<MessageQueue<T>> topicQueue(const std::string& topic) {
    static std::mutex registryMutex;
    static std::unordered_map<std::string, std::shared_ptr<MessageQueue<T>>> registry;
    std::lock_guard<std::mutex> lock(registryMutex);
    auto it = registry.find(topic);
    if (it == registry.end()) {
        it = registry.emplace(topic, std::make_shared<MessageQueue<T>>()).first;
    }
    return it->second;
}

}  // namespace dagflow
