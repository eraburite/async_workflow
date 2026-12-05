#pragma once

// 异步 IO 后端接缝：协程层只依赖本接口，不感知后端形态。
// submit()/submitWrite() 返回 future，调用方可以在任意线程等待其完成。

#include <cstddef>
#include <exception>
#include <fstream>
#include <functional>
#include <future>
#include <memory>
#include <stdexcept>
#include <string>
#include <utility>

namespace coroio {

class IAsyncProvider {
public:
    virtual ~IAsyncProvider() = default;

    // 把一段工作交给后端执行。线程池后端把它投到池线程；原生后端在调用线程内联提交。
    virtual std::future<void> submit(std::function<void()> f) = 0;

    // 写文件。默认语义是阻塞写，但由后端决定在哪个线程执行。
    virtual std::future<std::size_t> submitWrite(const std::string& path, std::string data) = 0;

    // 是否为内核级异步后端。线程池后端恒 false；原生后端返回运行时可用性。
    virtual bool nativeAsync() const = 0;

protected:
    // 供各后端复用的阻塞写回落（std::async 保证不阻塞当前线程）。
    static std::future<std::size_t> blockingWrite(const std::string& path, std::string data) {
        return std::async(std::launch::async,
                          [path = std::string(path), data = std::move(data)]() mutable -> std::size_t {
                              return writeFileBlocking(path, data);
                          });
    }

    // 纯阻塞写：失败抛异常，成功返回写入字节数。
    static std::size_t writeFileBlocking(const std::string& path, const std::string& data) {
        std::ofstream out(path, std::ios::binary | std::ios::trunc);
        if (!out) {
            throw std::runtime_error("coroio: cannot open file for write: " + path);
        }
        if (!data.empty()) {
            out.write(data.data(), static_cast<std::streamsize>(data.size()));
        }
        out.close();
        if (!out) {
            throw std::runtime_error("coroio: write failed: " + path);
        }
        return data.size();
    }
};

// 无注入后端时的安全回落：用 std::async 做阻塞写，不依赖任何平台或线程池。
class BlockingProvider final : public IAsyncProvider {
public:
    std::future<void> submit(std::function<void()> f) override {
        return std::async(std::launch::async, std::move(f));
    }
    std::future<std::size_t> submitWrite(const std::string& path, std::string data) override {
        return blockingWrite(path, std::move(data));
    }
    bool nativeAsync() const override { return false; }
};

namespace detail {
inline IAsyncProvider*& providerSlot() {
    static IAsyncProvider* p = nullptr;
    return p;
}
}  // namespace detail

// 进程级默认后端（对象注入点）：nullptr 表示使用 BlockingProvider。
inline IAsyncProvider* defaultProvider() { return detail::providerSlot(); }
inline void setDefaultProvider(IAsyncProvider* provider) { detail::providerSlot() = provider; }

inline IAsyncProvider& effectiveDefaultProvider() {
    IAsyncProvider* p = defaultProvider();
    static BlockingProvider fallback;
    return p ? *p : fallback;
}

}  // namespace coroio
