// coroio 基准：信号量 / AsyncOp 往返吞吐。
// 只使用 google benchmark 经典 API：for (auto _ : state) + BENCHMARK + BENCHMARK_MAIN。
//
// 共享状态说明：
//   - 反应堆是 EventLoop::instance() 进程级单例，只在 RoundTrip benchmark 内
//     通过局部 ReactorScope 启停，函数返回前一定 stop + join，不跨 benchmark 运行。
//   - InlineProvider 路径刻意不启动反应堆，用于验证 "submit 内同步完成"。
//   - 其余状态（信号量、计数器、provider、线程池）都是函数内局部变量，
//     不与其它 benchmark 共享，因此没有竞态。
//
// 协程体全部用具名函数 + 指针形参（CoroTask.h 的生命周期铁律），
// 不使用 [&]{...}() 临时闭包。

#include <benchmark/benchmark.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <future>
#include <memory>
#include <string>
#include <thread>
#include <utility>

#include "coroio/CoroIo.h"
#include "threadpool/ThreadPool.h"

namespace {

// ---------------------------------------------------------------------------
// 测试用后端：submit 内同步执行 work 并同步回调 done。
// doc/TESTS.md §8 明确指出 "submit 内同步完成" 只在 benchmark 的
// InlineProvider 中出现，因此这里保留它作为该路径的验证入口。
// ---------------------------------------------------------------------------
class InlineProvider final : public coroio::IAsyncProvider {
public:
    std::future<void> submit(std::function<void()> f) override {
        f();  // done 回调在 submit 调用栈内被同步触发
        std::promise<void> ready;
        ready.set_value();
        return ready.get_future();
    }

    std::future<std::size_t> submitWrite(const std::string& path, std::string data) override {
        (void)path;
        std::promise<std::size_t> ready;
        ready.set_value(data.size());
        return ready.get_future();
    }

    bool nativeAsync() const override { return false; }
};

// 反应堆作用域：在计时循环外启动，析构时 stop + join，保证单例不残留。
class ReactorScope {
public:
    explicit ReactorScope(coroio::EventLoop& loop) : loop_(loop) {
        auto exited = std::make_shared<std::promise<void>>();
        exitFuture_ = exited->get_future();
        auto* loopPtr = &loop_;
        thread_ = std::thread([loopPtr, exited] {
            loopPtr->run();
            exited->set_value();
        });
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
        while (!loop_.running() && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::yield();
        }
    }

    ~ReactorScope() {
        loop_.stop();
        if (exitFuture_.wait_for(std::chrono::seconds(3)) != std::future_status::ready) {
            loop_.stop();
        }
        if (thread_.joinable()) {
            thread_.join();
        }
    }

    ReactorScope(const ReactorScope&) = delete;
    ReactorScope& operator=(const ReactorScope&) = delete;

private:
    coroio::EventLoop& loop_;
    std::future<void> exitFuture_;
    std::thread thread_;
};

// 信号量快路径：permits 充足时 acquire() 在 await_ready 内直接抢到配额，
// 整个协程在当前线程同步跑完，不需要反应堆。
coroio::CoroTask<int> semaphoreBody(coroio::AsyncSemaphore* sem,
                                    std::atomic<std::int64_t>* counter,
                                    int workUnits) {
    co_await sem->acquire();
    std::int64_t acc = 0;
    for (int i = 0; i < workUnits; ++i) {
        acc += static_cast<std::int64_t>(i);
    }
    counter->fetch_add(1, std::memory_order_relaxed);
    sem->release();
    co_return static_cast<int>(acc & 0x7FFFFFFF);
}

// 竞争路径：唯一配额，未抢到的协程挂入 waiters，由 release() 就地恢复。
coroio::CoroTask<int> asyncOpBody(coroio::IAsyncProvider* provider,
                                  coroio::EventLoop* loop,
                                  std::atomic<std::int64_t>* counter,
                                  int value) {
    const int result = co_await coroio::AsyncOp<int>(
        [provider, value](auto done) {
            provider->submit([done, value]() mutable { done(value, nullptr); });
        },
        loop);
    counter->fetch_add(1, std::memory_order_relaxed);
    co_return result;
}

// ---------------------------------------------------------------------------
// 1) 信号量无竞争 acquire/release 吞吐
// ---------------------------------------------------------------------------
// ->Threads(1)/Threads(4) 下每个线程持有自己的局部信号量，不共享可变状态。
static void BM_AsyncSemaphore_Uncontended(benchmark::State& state) {
    coroio::AsyncSemaphore sem(1);
    std::atomic<std::int64_t> completed{0};

    for (auto _ : state) {
        auto task = semaphoreBody(&sem, &completed, 64);
        const int value = task.get();  // 当前线程同步驱动
        benchmark::DoNotOptimize(value);
    }
    state.counters["completed"] =
        static_cast<double>(completed.load(std::memory_order_relaxed));
}
BENCHMARK(BM_AsyncSemaphore_Uncontended)->Threads(1)->Threads(4);

// ---------------------------------------------------------------------------
// 2) 信号量竞争吞吐：两个参与者抢同一个配额，触发挂起/恢复路径
// ---------------------------------------------------------------------------
static void BM_AsyncSemaphore_Contended(benchmark::State& state) {
    coroio::AsyncSemaphore sem(1);
    std::atomic<std::int64_t> completed{0};
    std::atomic<bool> stop{false};

    // 后台竞争者与 benchmark 线程共享局部信号量（sem 自身线程安全）。
    std::thread contender([&] {
        while (!stop.load(std::memory_order_relaxed)) {
            auto task = semaphoreBody(&sem, &completed, 64);
            const int value = task.get();
            benchmark::DoNotOptimize(value);
        }
    });

    for (auto _ : state) {
        auto task = semaphoreBody(&sem, &completed, 64);
        const int value = task.get();
        benchmark::DoNotOptimize(value);
    }

    stop.store(true, std::memory_order_relaxed);
    sem.release();  // 唤醒可能挂在 acquire() 上的后台协程，保证 join 可收敛
    contender.join();
    state.counters["completed"] =
        static_cast<double>(completed.load(std::memory_order_relaxed));
}
BENCHMARK(BM_AsyncSemaphore_Contended);

// ---------------------------------------------------------------------------
// 3) AsyncOp + InlineProvider：submit 内同步完成路径
// ---------------------------------------------------------------------------
static void BM_AsyncOp_InlineComplete(benchmark::State& state) {
    coroio::EventLoop& loop = coroio::EventLoop::instance();
    if (loop.running()) {
        state.SkipWithError("InlineProvider benchmark needs a non-running reactor");
        return;
    }

    InlineProvider provider;
    std::atomic<std::int64_t> completed{0};
    const std::size_t resumedBefore = loop.resumedCount();

    for (auto _ : state) {
        auto task = asyncOpBody(&provider, &loop, &completed, 42);
        const int value = task.get();  // done 在 submit 内触发，协程就地跑完
        benchmark::DoNotOptimize(value);
    }

    // 验证同步完成路径：反应堆一次都没有 resume 过本 benchmark 的协程。
    if (loop.resumedCount() != resumedBefore) {
        state.SkipWithError("AsyncOp was resumed by reactor instead of inline");
    }
    state.counters["completed"] =
        static_cast<double>(completed.load(std::memory_order_relaxed));
}
BENCHMARK(BM_AsyncOp_InlineComplete);

// ---------------------------------------------------------------------------
// 4) AsyncOp + ThreadPoolProvider：完整异步往返（反应堆 -> 池 -> 反应堆）
// ---------------------------------------------------------------------------
static void BM_AsyncOp_ThreadPoolRoundTrip(benchmark::State& state) {
    ThreadPoolConfig cfg;
    cfg.MinThreadCount(2).MaxThreadCount(2).EnableMonitor(false);
    ThreadPool pool(cfg);  // 循环外构造，计时从第一个迭代开始
    coroio::ThreadPoolProvider provider(pool);

    coroio::EventLoop& loop = coroio::EventLoop::instance();
    ReactorScope reactor(loop);  // 循环外启动反应堆，析构时 stop + join
    if (!loop.running()) {
        state.SkipWithError("reactor failed to start");
        return;
    }

    std::atomic<std::int64_t> completed{0};
    for (auto _ : state) {
        auto task = asyncOpBody(&provider, &loop, &completed, 42);
        task.startOn(loop);
        // 反应堆恢复是异步的：不能假设 get() 能自行驱动已交给反应堆的协程。
        // 有界等待既避免测试进程挂死，也能把"完成回调没回到反应堆"暴露为 SKIP。
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while (!task.done() && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::yield();
        }
        if (!task.done()) {
            state.SkipWithError("AsyncOp round-trip did not complete");
            return;
        }
        const int value = task.get();
        benchmark::DoNotOptimize(value);
    }
    state.counters["completed"] =
        static_cast<double>(completed.load(std::memory_order_relaxed));
}
BENCHMARK(BM_AsyncOp_ThreadPoolRoundTrip);

}  // namespace

BENCHMARK_MAIN();
