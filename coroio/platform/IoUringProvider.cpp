#include "coroio/platform/IoUringProvider.h"

#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <exception>
#include <future>
#include <mutex>
#include <stdexcept>
#include <system_error>
#include <thread>
#include <utility>

#if defined(COROIO_HAS_IO_URING)
#include <fcntl.h>
#include <liburing.h>
#include <sys/stat.h>
#include <unistd.h>
#endif

namespace coroio {

#if defined(COROIO_HAS_IO_URING)

namespace {

struct WriteRequest {
    std::string path;
    std::string data;
    std::promise<std::size_t> result;
    int fd = -1;
    std::size_t offset = 0;
    // 0 = openat, 1 = write, 2 = close
    int stage = 0;
};

}  // namespace

struct IoUringProvider::Impl {
    io_uring ring{};
    std::mutex submitMtx;
    std::atomic<bool> available{false};
    std::atomic<bool> stopping{false};
    std::thread reaper;

    bool probeRing() {
        io_uring_sqe* sqe = io_uring_get_sqe(&ring);
        if (!sqe) {
            return false;
        }
        io_uring_prep_nop(sqe);
        io_uring_sqe_set_data(sqe, nullptr);
        if (io_uring_submit(&ring) != 1) {
            return false;
        }

        // liburing 头/库存在只代表编译期可用；WSL2 等环境可能禁用 io_uring。
        // 等一个 NOP CQE 作为运行时探测，避免 queue_init 成功但 wait_cqe 永久阻塞。
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(200);
        while (std::chrono::steady_clock::now() < deadline) {
            io_uring_cqe* cqe = nullptr;
            const int rc = io_uring_peek_cqe(&ring, &cqe);
            if (rc == 0 && cqe) {
                const bool ok = cqe->res >= 0 || cqe->res == -EINTR;
                io_uring_cqe_seen(&ring, cqe);
                return ok;
            }
            if (rc < 0 && rc != -EINTR && rc != -EAGAIN) {
                return false;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        return false;
    }

    Impl() {
        if (io_uring_queue_init(128, &ring, 0) != 0) {
            return;
        }
        if (!probeRing()) {
            io_uring_queue_exit(&ring);
            return;
        }
        available.store(true, std::memory_order_release);
        reaper = std::thread([this] { reapLoop(); });
    }

    ~Impl() {
        stopping.store(true, std::memory_order_release);
        if (available.load(std::memory_order_acquire)) {
            // 用一个 nop 唤醒守候在 io_uring_wait_cqe 上的收割线程。
            std::lock_guard<std::mutex> lock(submitMtx);
            io_uring_sqe* sqe = io_uring_get_sqe(&ring);
            if (sqe) {
                io_uring_prep_nop(sqe);
                io_uring_sqe_set_data(sqe, nullptr);
                io_uring_submit(&ring);
            }
        }
        if (reaper.joinable()) {
            reaper.join();
        }
        if (available.load(std::memory_order_acquire)) {
            io_uring_queue_exit(&ring);
        }
    }

    void fail(WriteRequest* req, int error) {
        if (req->fd >= 0) {
            ::close(req->fd);
        }
        req->result.set_exception(std::make_exception_ptr(
            std::system_error(error, std::generic_category(), "coroio io_uring write")));
        delete req;
    }

    void submitOpen(WriteRequest* req) {
        std::lock_guard<std::mutex> lock(submitMtx);
        io_uring_sqe* sqe = io_uring_get_sqe(&ring);
        if (!sqe) {
            fail(req, EAGAIN);
            return;
        }
        io_uring_prep_openat(sqe, AT_FDCWD, req->path.c_str(),
                             O_WRONLY | O_CREAT | O_TRUNC, 0644);
        io_uring_sqe_set_data(sqe, req);
        io_uring_submit(&ring);
    }

    void submitWrite(WriteRequest* req) {
        std::lock_guard<std::mutex> lock(submitMtx);
        io_uring_sqe* sqe = io_uring_get_sqe(&ring);
        if (!sqe) {
            fail(req, EAGAIN);
            return;
        }
        req->stage = 1;
        io_uring_prep_write(sqe, req->fd, req->data.data() + req->offset,
                            req->data.size() - req->offset,
                            static_cast<off_t>(req->offset));
        io_uring_sqe_set_data(sqe, req);
        io_uring_submit(&ring);
    }

    void submitClose(WriteRequest* req) {
        std::lock_guard<std::mutex> lock(submitMtx);
        io_uring_sqe* sqe = io_uring_get_sqe(&ring);
        if (!sqe) {
            fail(req, EAGAIN);
            return;
        }
        req->stage = 2;
        io_uring_prep_close(sqe, req->fd);
        io_uring_sqe_set_data(sqe, req);
        io_uring_submit(&ring);
    }

    void reapLoop() {
        while (!stopping.load(std::memory_order_acquire)) {
            io_uring_cqe* cqe = nullptr;
            int rc = io_uring_wait_cqe(&ring, &cqe);
            if (rc < 0) {
                if (rc == -EINTR) {
                    continue;
                }
                break;
            }
            WriteRequest* req = reinterpret_cast<WriteRequest*>(
                static_cast<std::uintptr_t>(cqe->user_data));
            int res = cqe->res;
            io_uring_cqe_seen(&ring, cqe);
            if (!req) {
                continue;  // 停止用的 nop
            }
            if (res < 0) {
                fail(req, -res);
                continue;
            }
            if (req->stage == 0) {
                req->fd = res;
                submitWrite(req);
            } else if (req->stage == 1) {
                req->offset += static_cast<std::size_t>(res);
                if (req->offset < req->data.size()) {
                    submitWrite(req);
                } else {
                    submitClose(req);
                }
            } else {
                req->result.set_value(req->offset);
                delete req;
            }
        }
    }
};

#else

struct IoUringProvider::Impl {
    // 未探测到 liburing：不打开任何平台头文件，全部走安全回落。
};

#endif

IoUringProvider::IoUringProvider() : impl_(std::make_unique<Impl>()) {}
IoUringProvider::~IoUringProvider() = default;

std::future<void> IoUringProvider::submit(std::function<void()> f) {
#if defined(COROIO_HAS_IO_URING)
    if (impl_->available.load(std::memory_order_acquire)) {
        // 原生后端：提交动作在调用线程内联，真正异步的是内核 IO。
        std::promise<void> p;
        try {
            f();
            p.set_value();
        } catch (...) {
            p.set_exception(std::current_exception());
        }
        return p.get_future();
    }
#endif
    return std::async(std::launch::async, std::move(f));
}

std::future<std::size_t> IoUringProvider::submitWrite(const std::string& path,
                                                      std::string data) {
#if defined(COROIO_HAS_IO_URING)
    if (impl_->available.load(std::memory_order_acquire)) {
        WriteRequest* req = new WriteRequest;
        std::future<std::size_t> fut = req->result.get_future();
        req->path = path;
        req->data = std::move(data);
        impl_->submitOpen(req);
        return fut;
    }
#endif
    return blockingWrite(path, std::move(data));
}

bool IoUringProvider::nativeAsync() const {
#if defined(COROIO_HAS_IO_URING)
    return impl_->available.load(std::memory_order_acquire);
#else
    return false;
#endif
}

bool IoUringProvider::supported() {
    IoUringProvider probe;
    return probe.nativeAsync();
}

}  // namespace coroio
