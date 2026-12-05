#pragma once

#include <cmath>
#include <cstddef>
#include <stdexcept>
#include <vector>

namespace tpbase {

enum class DistanceType {
    Euclidean,
    Cosine,
    Manhattan
};

inline double euclideanDistance(const std::vector<double>& a, const std::vector<double>& b) {
    const std::size_t n = a.size() < b.size() ? a.size() : b.size();
    double sum = 0.0;
    for (std::size_t i = 0; i < n; ++i) {
        const double d = a[i] - b[i];
        sum += d * d;
    }
    return std::sqrt(sum);
}

inline double manhattanDistance(const std::vector<double>& a, const std::vector<double>& b) {
    const std::size_t n = a.size() < b.size() ? a.size() : b.size();
    double sum = 0.0;
    for (std::size_t i = 0; i < n; ++i) {
        sum += std::abs(a[i] - b[i]);
    }
    return sum;
}

// 余弦距离 = 1 - 余弦相似度；零向量无方向，返回 1。
inline double cosineDistance(const std::vector<double>& a, const std::vector<double>& b) {
    const std::size_t n = a.size() < b.size() ? a.size() : b.size();
    double dot = 0.0, na = 0.0, nb = 0.0;
    for (std::size_t i = 0; i < n; ++i) {
        dot += a[i] * b[i];
        na += a[i] * a[i];
        nb += b[i] * b[i];
    }
    if (na <= 0.0 || nb <= 0.0) {
        return 1.0;
    }
    const double cosine = dot / (std::sqrt(na) * std::sqrt(nb));
    return 1.0 - cosine;
}

class DistanceCalculator {
public:
    explicit DistanceCalculator(DistanceType type = DistanceType::Euclidean) : m_type(type) {}

    double calculate(const std::vector<double>& a, const std::vector<double>& b) const {
        if (a.size() != b.size()) {
            return 0.0;
        }
        switch (m_type) {
        case DistanceType::Cosine:    return cosineDistance(a, b);
        case DistanceType::Manhattan: return manhattanDistance(a, b);
        case DistanceType::Euclidean:
        default:                      return euclideanDistance(a, b);
        }
    }

    double operator()(const std::vector<double>& a, const std::vector<double>& b) const {
        return calculate(a, b);
    }

    // 批量接口：维度不一致的单项返回 0，不抛异常也不中断整批。
    std::vector<double> calculateBatch(const std::vector<std::vector<double>>& left,
                                       const std::vector<std::vector<double>>& right) const {
        const std::size_t n = left.size() < right.size() ? left.size() : right.size();
        std::vector<double> result;
        result.reserve(n);
        for (std::size_t i = 0; i < n; ++i) {
            result.push_back(calculate(left[i], right[i]));
        }
        return result;
    }

    std::vector<double> batchCalculate(const std::vector<std::vector<double>>& left,
                                       const std::vector<std::vector<double>>& right) const {
        return calculateBatch(left, right);
    }

    DistanceType type() const { return m_type; }
    DistanceType Type() const { return m_type; }
    void setType(DistanceType type) { m_type = type; }

private:
    DistanceType m_type;
};

}  // namespace tpbase

using tpbase::DistanceCalculator;
using tpbase::DistanceType;
