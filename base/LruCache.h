#pragma once

#include <cstddef>
#include <list>
#include <unordered_map>
#include <utility>

namespace tpbase {

// 容量固定的 LRU：get() 刷新热度，满容量时淘汰最久未使用项。
template <class K, class V>
class LruCache {
public:
    using key_type    = K;
    using mapped_type = V;

    explicit LruCache(std::size_t capacity = 16) : m_capacity(capacity == 0 ? 1 : capacity) {}

    V* get(const K& key) {
        auto it = m_index.find(key);
        if (it == m_index.end()) {
            return nullptr;
        }
        m_items.splice(m_items.begin(), m_items, it->second);
        return &it->second->second;
    }

    const V* get(const K& key) const {
        auto it = m_index.find(key);
        if (it == m_index.end()) {
            return nullptr;
        }
        return &it->second->second;
    }

    bool contains(const K& key) const { return m_index.find(key) != m_index.end(); }

    template <class KB, class VB>
    void put(KB&& key, VB&& value) {
        K storage(std::forward<KB>(key));
        auto it = m_index.find(storage);
        if (it != m_index.end()) {
            it->second->second = std::forward<VB>(value);
            m_items.splice(m_items.begin(), m_items, it->second);
            return;
        }
        if (m_items.size() >= m_capacity) {
            m_index.erase(m_items.back().first);
            m_items.pop_back();
        }
        m_items.push_front(std::make_pair(std::move(storage), V(std::forward<VB>(value))));
        m_index.emplace(m_items.front().first, m_items.begin());
    }

    std::size_t size() const { return m_items.size(); }
    bool empty() const { return m_items.empty(); }
    std::size_t capacity() const { return m_capacity; }
    void clear() {
        m_items.clear();
        m_index.clear();
    }

private:
    std::size_t                             m_capacity;
    std::list<std::pair<K, V>>              m_items;
    std::unordered_map<K, typename std::list<std::pair<K, V>>::iterator> m_index;
};

}  // namespace tpbase

using tpbase::LruCache;
