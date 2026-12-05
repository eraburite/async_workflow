#pragma once

#include <string>
#include <utility>

namespace dagflow {

// 执行状态跨层传递的值对象。
// 错误码约定：0 成功；-1 一般错误；-2 取消；-3 保留。
class DagStatus {
public:
    DagStatus() = default;
    DagStatus(int code, std::string message) : m_code(code), m_message(std::move(message)) {}

    static DagStatus success() { return DagStatus(0, std::string()); }
    static DagStatus fail(std::string msg, int code = -1) { return DagStatus(code, std::move(msg)); }

    bool isOK() const { return m_code == 0; }
    explicit operator bool() const { return isOK(); }

    int code() const { return m_code; }
    const std::string& message() const { return m_message; }

private:
    int m_code = 0;
    std::string m_message;
};

}  // namespace dagflow
