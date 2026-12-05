#pragma once

#include <memory>
#include <mutex>
#include <string>
#include <type_traits>
#include <typeindex>
#include <unordered_map>
#include <utility>

namespace dagflow {

// 类型安全黑板：type_index 校验 + static_pointer_cast 读取，零 dynamic_cast。
class ParamStore {
public:
    template <class T, class... Args>
    T* create(std::string name, Args&&... args) {
        static_assert(!std::is_polymorphic_v<T>,
                      "ParamStore data should be non-polymorphic types");
        auto holder = std::make_shared<Holder>();
        holder->type = std::type_index(typeid(T));
        holder->data = std::static_pointer_cast<void>(
            std::make_shared<T>(std::forward<Args>(args)...));
        T* raw = static_cast<T*>(holder->data.get());
        std::lock_guard<std::mutex> lock(m_mutex);
        m_entries[std::move(name)] = std::move(holder);
        return raw;
    }

    template <class T>
    T* find(const std::string& name) const {
        std::lock_guard<std::mutex> lock(m_mutex);
        auto it = m_entries.find(name);
        if (it == m_entries.end() || it->second->type != std::type_index(typeid(T))) {
            return nullptr;
        }
        return static_cast<T*>(it->second->data.get());
    }

    bool contains(const std::string& name) const {
        std::lock_guard<std::mutex> lock(m_mutex);
        return m_entries.find(name) != m_entries.end();
    }

    bool erase(const std::string& name) {
        std::lock_guard<std::mutex> lock(m_mutex);
        return m_entries.erase(name) != 0;
    }

    void clear() {
        std::lock_guard<std::mutex> lock(m_mutex);
        m_entries.clear();
    }

    std::size_t size() const {
        std::lock_guard<std::mutex> lock(m_mutex);
        return m_entries.size();
    }

private:
    struct Holder {
        std::type_index type{typeid(void)};
        std::shared_ptr<void> data;
    };

    mutable std::mutex m_mutex;
    std::unordered_map<std::string, std::shared_ptr<Holder>> m_entries;
};

}  // namespace dagflow
