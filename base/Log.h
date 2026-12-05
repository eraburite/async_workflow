#pragma once

#include <atomic>
#include <cstdio>
#include <functional>
#include <memory>
#include <string>
#include <vector>

#ifndef TP_ENABLE_SPDLOG
#define TP_ENABLE_SPDLOG 0
#endif

// spdlog 是可选依赖：开关关闭或头文件缺失时一律回退 printf。
#if TP_ENABLE_SPDLOG && defined(__has_include)
#if __has_include(<spdlog/spdlog.h>)
#define TP_HAS_SPDLOG 1
#endif
#endif
#ifndef TP_HAS_SPDLOG
#define TP_HAS_SPDLOG 0
#endif

#if TP_HAS_SPDLOG
#include <spdlog/sinks/rotating_file_sink.h>
#include <spdlog/sinks/stdout_color_sinks.h>
#include <spdlog/spdlog.h>
#endif

namespace tplog {

enum class LogLevel {
    eTrace = 0,
    eDebug = 1,
    eInfo  = 2,
    eWarn  = 3,
    eError = 4,
    eCritical = 5,
    eOff   = 6
};

inline std::atomic<int>& LevelSlot() {
    static std::atomic<int> level(static_cast<int>(LogLevel::eInfo));
    return level;
}

inline LogLevel GetLevel() {
    return static_cast<LogLevel>(LevelSlot().load(std::memory_order_relaxed));
}

inline void SetLevel(LogLevel level) {
    LevelSlot().store(static_cast<int>(level), std::memory_order_relaxed);
#if TP_HAS_SPDLOG
    spdlog::set_level(static_cast<spdlog::level::level_enum>(level));
#endif
}

using Sink = std::function<void(LogLevel, const std::string&)>;

inline Sink& SinkSlot() {
    static Sink sink;
    return sink;
}

inline void SetSink(Sink sink) {
    SinkSlot() = std::move(sink);
}

inline const char* LevelName(LogLevel level) {
    switch (level) {
    case LogLevel::eTrace:    return "T";
    case LogLevel::eDebug:    return "D";
    case LogLevel::eInfo:     return "I";
    case LogLevel::eWarn:     return "W";
    case LogLevel::eError:    return "E";
    case LogLevel::eCritical: return "C";
    default:                  return "-";
    }
}

inline void InitializeLogging(const std::string& name = "tp", const std::string& directory = "logs") {
#if TP_HAS_SPDLOG
    try {
        auto console = std::make_shared<spdlog::sinks::stdout_color_sink_mt>();
        auto file    = std::make_shared<spdlog::sinks::rotating_file_sink_mt>(
            directory + "/" + name + ".log", 1024 * 1024 * 8, 3);
        std::vector<spdlog::sink_ptr> sinks{console, file};
        auto logger = std::make_shared<spdlog::logger>(name, sinks.begin(), sinks.end());
        logger->set_level(spdlog::level::trace);
        spdlog::register_logger(logger);
        spdlog::set_default_logger(logger);
        spdlog::flush_on(spdlog::level::warn);
    } catch (...) {
        // 日志初始化失败不得影响业务；继续走默认控制台。
    }
#else
    (void)name;
    (void)directory;
#endif
}

// fmt 为 printf 风格；参数包为空时也合法（__VA_ARGS__ 至少含 fmt）。
template <class... Args>
inline void Log(LogLevel level, const char* tag, const char* file, int line, const char* func,
                const char* fmt, Args&&... args) {
    if (static_cast<int>(level) < LevelSlot().load(std::memory_order_relaxed)) {
        return;
    }
    char message[2048];
    int  written = 0;
    if constexpr (sizeof...(Args) == 0) {
        // 无格式参数时 fmt 只当纯文本使用；显式 "%s" 规避 GCC 的 -Wformat-security。
        written = std::snprintf(message, sizeof(message), "%s", fmt);
    } else {
        written = std::snprintf(message, sizeof(message), fmt, args...);
    }
    if (written < 0) {
        message[0] = '\0';
    }
    char output[2560];
    std::snprintf(output, sizeof(output), "[%s][%s] %s:%d %s | %s", LevelName(level), tag, file, line,
                  func, message);
    if (Sink& sink = SinkSlot(); sink) {
        sink(level, output);
    }
#if TP_HAS_SPDLOG
    spdlog::log(static_cast<spdlog::level::level_enum>(level), "{}", output);
#else
    std::fputs(output, stderr);
    std::fputc('\n', stderr);
#endif
}

}  // namespace tplog

// 刻意使用 (tag, ...) 形式：等价于需求中的 (tag, fmt, ...)，但不需要
// __VA_OPT__ / ##__VA_ARGS__，MSVC 传统预处理器与 GCC 下行为一致。
#define LOGT(tag, ...) ::tplog::Log(::tplog::LogLevel::eTrace, (tag), __FILE__, __LINE__, __func__, __VA_ARGS__)
#define LOGD(tag, ...) ::tplog::Log(::tplog::LogLevel::eDebug, (tag), __FILE__, __LINE__, __func__, __VA_ARGS__)
#define LOGI(tag, ...) ::tplog::Log(::tplog::LogLevel::eInfo,  (tag), __FILE__, __LINE__, __func__, __VA_ARGS__)
#define LOGW(tag, ...) ::tplog::Log(::tplog::LogLevel::eWarn,  (tag), __FILE__, __LINE__, __func__, __VA_ARGS__)
#define LOGE(tag, ...) ::tplog::Log(::tplog::LogLevel::eError, (tag), __FILE__, __LINE__, __func__, __VA_ARGS__)
#define LOGC(tag, ...) ::tplog::Log(::tplog::LogLevel::eCritical, (tag), __FILE__, __LINE__, __func__, __VA_ARGS__)
