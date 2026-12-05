#pragma once

#include <cstddef>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>

namespace tpbase {

// 前缀树：search 精确匹配，startsWith 只检查前缀。
template <class V>
class Trie {
public:
    Trie() : m_root(std::make_unique<Node>()) {}

    bool insert(const std::string& word, const V& value) {
        Node* node = m_root.get();
        for (char c : word) {
            auto it = node->children.find(c);
            if (it == node->children.end()) {
                it = node->children.emplace(c, std::make_unique<Node>()).first;
            }
            node = it->second.get();
        }
        const bool isNew = !node->terminal;
        node->terminal = true;
        node->value = value;
        return isNew;
    }

    bool insert(const std::string& word) { return insert(word, V{}); }

    V* search(const std::string& word) {
        Node* node = find(word);
        return node && node->terminal ? &*node->value : nullptr;
    }

    const V* search(const std::string& word) const {
        const Node* node = find(word);
        return node && node->terminal ? &*node->value : nullptr;
    }

    bool contains(const std::string& word) const {
        const Node* node = find(word);
        return node && node->terminal;
    }

    bool startsWith(const std::string& prefix) const { return find(prefix) != nullptr; }

    bool erase(const std::string& word) {
        Node* node = m_root.get();
        for (char c : word) {
            auto it = node->children.find(c);
            if (it == node->children.end()) {
                return false;
            }
            node = it->second.get();
        }
        if (!node->terminal) {
            return false;
        }
        node->terminal = false;
        node->value.reset();
        return true;
    }

    void clear() { m_root = std::make_unique<Node>(); }

private:
    struct Node {
        std::unordered_map<char, std::unique_ptr<Node>> children;
        std::optional<V> value;
        bool terminal = false;
    };

    Node* find(const std::string& text) const {
        const Node* node = m_root.get();
        for (char c : text) {
            auto it = node->children.find(c);
            if (it == node->children.end()) {
                return nullptr;
            }
            node = it->second.get();
        }
        return const_cast<Node*>(node);
    }

    std::unique_ptr<Node> m_root;
};

}  // namespace tpbase

using tpbase::Trie;
