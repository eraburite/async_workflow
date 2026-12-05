#include "coroio/platform/IoRingProvider.h"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <exception>
#include <future>
#include <mutex>
#include <stdexcept>
#include <string>
#include <system_error>
#include <unordered_map>
#include <utility>
#include <vector>

#if defined(COROIO_HAS_IO_RING)
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <windows.h>

#include <ioringapi.h>
#endif

namespace coroio {

#if defined(COROIO_HAS_IO_RING)

namespace {

constexpr std::size_t kIoRingQueueSize = 64;
constexpr std::size_t kIoRingMaxChunk = 64 * 1024;
constexpr int kWriteOpCode = 5;  // IORING_OP_WRITE（SDK 版本差异下用数值规避枚举缺失）
constexpr int kIoRingVersion3 = 300;

using QueryCapabilitiesFn = HRESULT(WINAPI*)(IORING_CAPABILITIES*);
using CreateRingFn = HRESULT(WINAPI*)(IORING_VERSION, IORING_CREATE_FLAGS, UINT32, UINT32, HIORING*);
using SubmitRingFn = HRESULT(WINAPI*)(HIORING, UINT32, UINT32, UINT32*);
using PopCompletionFn = HRESULT(WINAPI*)(HIORING, IORING_CQE*);
using CloseRingFn = HRESULT(WINAPI*)(HIORING);
using SetCompletionEventFn = HRESULT(WINAPI*)(HIORING, HANDLE);
using IsOpSupportedFn = BOOL(WINAPI*)(HIORING, IORING_OP_CODE);
using BuildWriteFn = HRESULT(WINAPI*)(HIORING, IORING_HANDLE_REF, IORING_BUFFER_REF, UINT32, UINT64,
                                      FILE_WRITE_FLAGS, UINT_PTR, IORING_SQE_FLAGS);

std::error_code errorFromHResult(HRESULT hr) {
    if (HRESULT_FACILITY(hr) == FACILITY_WIN32) {
        return {static_cast<int>(HRESULT_CODE(hr)), std::system_category()};
    }
    return {static_cast<int>(hr), std::generic_category()};
}

bool utf8ToWide(const std::string& input, std::wstring& output) {
    if (input.empty()) {
        return false;
    }
    const int size = ::MultiByteToWideChar(CP_UTF8, 0, input.c_str(),
                                           static_cast<int>(input.size()), nullptr, 0);
    if (size <= 0) {
        return false;
    }
    output.assign(static_cast<std::size_t>(size), L'\0');
    return ::MultiByteToWideChar(CP_UTF8, 0, input.c_str(), static_cast<int>(input.size()),
                                 output.data(), size) == size;
}

struct WriteRequest {
    std::promise<std::size_t> result;
    std::string data;
    HANDLE file = INVALID_HANDLE_VALUE;
    UINT_PTR id = 0;
    std::size_t offset = 0;
};

}  // namespace

struct IoRingProvider::Impl {
    std::vector<HMODULE> loadedModules;
    std::vector<HMODULE> borrowedModules;

    QueryCapabilitiesFn queryCapabilities = nullptr;
    CreateRingFn createRing = nullptr;
    SubmitRingFn submitRing = nullptr;
    PopCompletionFn popCompletion = nullptr;
    CloseRingFn closeRing = nullptr;
    SetCompletionEventFn setCompletionEvent = nullptr;
    IsOpSupportedFn isOpSupported = nullptr;
    BuildWriteFn buildWrite = nullptr;

    HIORING ring{};
    HANDLE completionEvent = nullptr;
    bool hasCompletionEvent = false;

    std::atomic<bool> available{false};
    std::atomic<bool> stopping{false};
    std::atomic<std::size_t> nativeWrites{0};
    std::thread reaper;

    std::mutex mtx;
    std::unordered_map<UINT_PTR, WriteRequest*> requests;
    UINT_PTR nextId = 1;

    Impl() {
#if defined(COROIO_HAS_IO_RING)
        loadSymbols();
        if (!createRing || !submitRing || !popCompletion || !closeRing || !buildWrite) {
            return;
        }

        IORING_VERSION version = static_cast<IORING_VERSION>(kIoRingVersion3);
        if (queryCapabilities) {
            IORING_CAPABILITIES caps{};
            if (FAILED(queryCapabilities(&caps)) ||
                static_cast<int>(caps.MaxVersion) < kIoRingVersion3) {
                return;
            }
        }

        IORING_CREATE_FLAGS flags{};
        flags.Required = IORING_CREATE_REQUIRED_FLAGS_NONE;
        flags.Advisory = IORING_CREATE_ADVISORY_FLAGS_NONE;
        HIORING created{};
        if (FAILED(createRing(version, flags, static_cast<UINT32>(kIoRingQueueSize),
                              static_cast<UINT32>(kIoRingQueueSize * 2), &created)) ||
            created == nullptr) {
            return;
        }
        ring = created;

        if (isOpSupported && !isOpSupported(ring, static_cast<IORING_OP_CODE>(kWriteOpCode))) {
            closeRingValue(ring);
            ring = nullptr;
            return;
        }

        completionEvent = ::CreateEventW(nullptr, FALSE, FALSE, nullptr);
        if (completionEvent && setCompletionEvent &&
            SUCCEEDED(setCompletionEvent(ring, completionEvent))) {
            hasCompletionEvent = true;
        }

        // 即便 SetIoRingCompletionEvent 不可用，也保持 1ms 轮询；这里只要求 ring 可创建。
        available.store(true, std::memory_order_release);
        reaper = std::thread([this] { reapLoop(); });
#endif
    }

    ~Impl() {
#if defined(COROIO_HAS_IO_RING)
        stopping.store(true, std::memory_order_release);
        if (completionEvent) {
            ::SetEvent(completionEvent);
        }
        if (reaper.joinable()) {
            reaper.join();
        }
        {
            std::lock_guard<std::mutex> lock(mtx);
            for (auto& entry : requests) {
                failRequest(entry.second, ERROR_OPERATION_ABORTED);
            }
            requests.clear();
        }
        if (ring) {
            closeRingValue(ring);
            ring = nullptr;
        }
        if (completionEvent) {
            ::CloseHandle(completionEvent);
            completionEvent = nullptr;
        }
        for (auto it = loadedModules.rbegin(); it != loadedModules.rend(); ++it) {
            ::FreeLibrary(*it);
        }
        loadedModules.clear();
        borrowedModules.clear();
#endif
    }

    void loadSymbols() {
        static const wchar_t* const kApiSets[] = {
            L"api-ms-win-core-ioring-l1-1-1.dll",
            L"api-ms-win-core-ioring-l1-1-0.dll",
        };
        for (const wchar_t* name : kApiSets) {
            HMODULE module = ::LoadLibraryW(name);
            if (module) {
                loadedModules.push_back(module);
            }
        }
        HMODULE kernel32 = ::GetModuleHandleW(L"kernel32.dll");
        if (kernel32) {
            borrowedModules.push_back(kernel32);
        }

        queryCapabilities = resolve<QueryCapabilitiesFn>("QueryIoRingCapabilities");
        createRing = resolve<CreateRingFn>("CreateIoRing");
        submitRing = resolve<SubmitRingFn>("SubmitIoRing");
        popCompletion = resolve<PopCompletionFn>("PopIoRingCompletion");
        closeRing = resolve<CloseRingFn>("CloseIoRing");
        setCompletionEvent = resolve<SetCompletionEventFn>("SetIoRingCompletionEvent");
        isOpSupported = resolve<IsOpSupportedFn>("IsIoRingOpSupported");
        buildWrite = resolve<BuildWriteFn>("BuildIoRingWriteFile");
    }

    template <class Fn>
    Fn resolve(const char* name) {
        for (HMODULE module : loadedModules) {
            if (FARPROC proc = ::GetProcAddress(module, name)) {
                return reinterpret_cast<Fn>(proc);
            }
        }
        for (HMODULE module : borrowedModules) {
            if (FARPROC proc = ::GetProcAddress(module, name)) {
                return reinterpret_cast<Fn>(proc);
            }
        }
        return nullptr;
    }

    void closeRingValue(HIORING value) {
        if (closeRing && value) {
            closeRing(value);
        }
    }

    void failRequest(WriteRequest* req, HRESULT hr) {
        failRequest(req, errorFromHResult(hr));
    }

    void failRequest(WriteRequest* req, DWORD win32Error) {
        failRequest(req, std::error_code(static_cast<int>(win32Error), std::system_category()));
    }

    void failRequest(WriteRequest* req, std::error_code ec) {
        if (req->file != INVALID_HANDLE_VALUE) {
            ::CloseHandle(req->file);
            req->file = INVALID_HANDLE_VALUE;
        }
        req->result.set_exception(
            std::make_exception_ptr(std::system_error(ec, "coroio io ring write")));
        delete req;
    }

    // 调用方持 mtx；失败时请求已经被回收。
    bool queueWrite(WriteRequest* req) {
        const std::size_t remaining = req->data.size() - req->offset;
        if (remaining == 0) {
            return true;
        }
        const UINT32 chunk = static_cast<UINT32>(remaining < kIoRingMaxChunk ? remaining
                                                                             : kIoRingMaxChunk);
        IORING_HANDLE_REF fileRef(req->file);
        IORING_BUFFER_REF bufferRef(req->data.data() + req->offset);
        const HRESULT built =
            buildWrite(ring, fileRef, bufferRef, chunk, static_cast<UINT64>(req->offset),
                       static_cast<FILE_WRITE_FLAGS>(0), req->id,
                       static_cast<IORING_SQE_FLAGS>(0));
        if (FAILED(built)) {
            return false;
        }
        const HRESULT submitted = submitRing(ring, 0, 0, nullptr);
        return SUCCEEDED(submitted);
    }

    void reapLoop() {
        while (!stopping.load(std::memory_order_acquire)) {
            if (hasCompletionEvent) {
                ::WaitForSingleObject(completionEvent, 100);
            } else {
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }

            IORING_CQE cqe{};
            while (popCompletion(ring, &cqe) == S_OK) {
                WriteRequest* req = nullptr;
                {
                    std::lock_guard<std::mutex> lock(mtx);
                    auto it = requests.find(cqe.UserData);
                    if (it != requests.end()) {
                        req = it->second;
                        requests.erase(it);
                    }
                }
                if (!req) {
                    continue;
                }
                if (FAILED(cqe.ResultCode)) {
                    failRequest(req, cqe.ResultCode);
                    continue;
                }
                const std::size_t transferred = static_cast<std::size_t>(cqe.Information);
                if (transferred == 0 && req->offset < req->data.size()) {
                    failRequest(req, ERROR_WRITE_FAULT);
                    continue;
                }
                req->offset += transferred;
                if (req->offset < req->data.size()) {
                    std::lock_guard<std::mutex> lock(mtx);
                    // 分块写会在下次完成前重新回到 requests 表，否则后续 CQE 无法归属。
                    requests.emplace(req->id, req);
                    if (!queueWrite(req)) {
                        requests.erase(req->id);
                        failRequest(req, ERROR_IO_DEVICE);
                    }
                    continue;
                }
                ::CloseHandle(req->file);
                req->file = INVALID_HANDLE_VALUE;
                req->result.set_value(req->offset);
                delete req;
            }
        }
    }
};

#else

struct IoRingProvider::Impl {};

#endif

IoRingProvider::IoRingProvider() : impl_(std::make_unique<Impl>()) {}
IoRingProvider::~IoRingProvider() = default;

std::future<void> IoRingProvider::submit(std::function<void()> f) {
#if defined(COROIO_HAS_IO_RING)
    if (impl_->available.load(std::memory_order_acquire)) {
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

std::future<std::size_t> IoRingProvider::submitWrite(const std::string& path,
                                                     std::string data) {
#if defined(COROIO_HAS_IO_RING)
    if (impl_->available.load(std::memory_order_acquire)) {
        auto* req = new WriteRequest;
        std::future<std::size_t> future = req->result.get_future();
        req->data = std::move(data);

        std::wstring widePath;
        if (!utf8ToWide(path, widePath)) {
            req->result.set_exception(std::make_exception_ptr(
                std::system_error(std::error_code(ERROR_INVALID_PARAMETER, std::system_category()),
                                  "coroio io ring write")));
            delete req;
            return future;
        }
        req->file = ::CreateFileW(widePath.c_str(), GENERIC_WRITE, FILE_SHARE_READ, nullptr,
                                  CREATE_ALWAYS, FILE_ATTRIBUTE_NORMAL | FILE_FLAG_OVERLAPPED,
                                  nullptr);
        if (req->file == INVALID_HANDLE_VALUE) {
            const DWORD error = ::GetLastError();
            req->result.set_exception(std::make_exception_ptr(
                std::system_error(std::error_code(error, std::system_category()),
                                  "coroio io ring write")));
            delete req;
            return future;
        }
        if (req->data.empty()) {
            ::CloseHandle(req->file);
            req->result.set_value(0);
            delete req;
            return future;
        }

        bool queued = false;
        {
            std::lock_guard<std::mutex> lock(impl_->mtx);
            req->id = impl_->nextId++;
            impl_->requests.emplace(req->id, req);
            queued = impl_->queueWrite(req);
            if (!queued) {
                impl_->requests.erase(req->id);
            }
        }
        if (!queued) {
            impl_->failRequest(req, ERROR_IO_DEVICE);
            return future;
        }
        impl_->nativeWrites.fetch_add(1, std::memory_order_relaxed);
        return future;
    }
#endif
    return blockingWrite(path, std::move(data));
}

bool IoRingProvider::nativeAsync() const {
#if defined(COROIO_HAS_IO_RING)
    return impl_->available.load(std::memory_order_acquire);
#else
    return false;
#endif
}

std::size_t IoRingProvider::nativeWriteCount() const noexcept {
#if defined(COROIO_HAS_IO_RING)
    return impl_->nativeWrites.load(std::memory_order_relaxed);
#else
    return 0;
#endif
}

bool IoRingProvider::supported() {
    IoRingProvider probe;
    return probe.nativeAsync();
}

}  // namespace coroio
