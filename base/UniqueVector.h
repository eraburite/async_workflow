#pragma once

#include <algorithm>
#include <cstddef>
#include <initializer_list>
#include <utility>
#include <vector>

namespace tpbase {

// 去重且保留首次出现顺序；用线性查找，不要求 T 可哈希。
template <class T>
class UniqueVector {
public:
    using value_type = T;
    using iterator = typename std::vector<T>::iterator;
    using const_iterator = typename std::vector<T>::const_iterator;

    UniqueVector() = default;
    UniqueVector(std::initializer_list<T> init) {
        for (const auto& item : init) {
            push_back(item);
        }
    }

    bool push_back(const T& value) {
        if (contains(value)) {
            return false;
        }
        m_items.push_back(value);
        return true;
    }

    bool push_back(T&& value) {
        if (contains(value)) {
            return false;
        }
        m_items.push_back(std::move(value));
        return true;
    }

    template <class... Args>
    bool emplace_back(Args&&... args) {
        T value(std::forward<Args>(args)...);
        return push_back(std::move(value));
    }

    bool contains(const T& value) const {
        return std::find(m_items.begin(), m_items.end(), value) != m_items.end();
    }

    std::size_t size() const { return m_items.size(); }
    bool empty() const { return m_items.empty(); }
    void clear() { m_items.clear(); }
    void reserve(std::size_t n) { m_items.reserve(n); }

    T& operator[](std::size_t i) { return m_items[i]; }
    const T& operator[](std::size_t i) const { return m_items[i]; }
    T& at(std::size_t i) { return m_items.at(i); }
    const T& at(std::size_t i) const { return m_items.at(i); }

    iterator begin() { return m_items.begin(); }
    iterator end() { return m_items.end(); }
    const_iterator begin() const { return m_items.begin(); }
    const_iterator end() const { return m_items.end(); }
    const T* data() const { return m_items.data(); }

private:
    std::vector<T> m_items;
};

}  // namespace tpbase

using tpbase::UniqueVector;
