// integration_async_io.cpp
// 三模块集成示例（doc/CI-DESIGN.md §10）：
//
//   GenChunks  ──→ WriteShard#0 ─┐
//   ├─→ WriteShard#1 ─┼─→ VerifyFiles   dagflow：Wave 调度 1→3→1，maxParallelism=3
//   └─→ WriteShard#2 ─┘
//
// 角色分工：
//   dagflow   - 编排、黑板参数（ChunkStore / IoRuntime）、TimingRecorder 拦截器、lastReport()、带性能标注的 DagDump
//   coroio    - 每个写分片内的 writeChunk() 协程：AsyncSemaphore.acquire -> AsyncWrite -> release，
//               3 个 shard 各有独立 EventLoop/反应堆线程，续延回到所属 shard
//   threadpool - 两套池分离：DAG 自带 CpuBound() 计算池；coroio 的 ThreadPoolProvider 走独立 IoBound() 池
//
// 三个设计约束（对应 CI-DESIGN.md §10）：
//   1. 分池：DAG 节点会在自身线程等待协程结果；若 IO 作业投回同一池，会出现"等待者占满线程、
//      被等待者排队"的自饥饿。分开后两个池互不干扰。
//      反应堆侧则用 EventLoopGroup 按 shard 分流，避免单恢复点成为吞吐瓶颈。
//   2. 协程生命周期：writeChunk() 用具名函数 + 形参传数据，不用 [&]{...}() 立即调用；
//      节点 run() 内把所有任务 get() 收干净才返回，EventLoop::stop() 时无挂起协程。
//   3. 后端可替换：provider 只是 IAsyncProvider 的一个实现；换成 IoUringProvider/IoRingProvider
//      时，三个节点与协程代码无需改动。
//
// 本示例注册为 ctest 用例：失败返回非 0，成功返回 0。

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdio>
#include <fstream>
#include <future>
#include <iterator>
#include <memory>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "coroio/CoroIo.h"
#include "dagflow/DagFlow.h"
#include "threadpool/ThreadPool.h"

namespace {

// 有界等待兜底：绝不让 get() 在异常路径上无限阻塞。
template <class T>
bool waitDone(const coroio::CoroTask<T>& task, std::chrono::milliseconds timeout) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (!task.done() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return task.done();
}

// ---- 黑板参数（ParamStore 要求非多态类型）----

struct Chunk {
    std::string path;
    std::string data;
};

struct ChunkStore {
    std::vector<Chunk> chunks;
};

// 只存指针：对象本体在 main 栈上，生命周期覆盖整个 execute()。
struct IoRuntime {
    IoRuntime(coroio::EventLoopGroup* g, coroio::IAsyncProvider* p, coroio::AsyncSemaphore* s,
              std::atomic<int>* o, std::atomic<int>* f, std::atomic<int>* in,
              std::atomic<int>* pk)
        : group(g), provider(p), sem(s), ok(o), fail(f), inFlight(in), peak(pk) {}

    coroio::EventLoopGroup* group;
    coroio::IAsyncProvider* provider;
    coroio::AsyncSemaphore* sem;
    std::atomic<int>* ok;
    std::atomic<int>* fail;
    std::atomic<int>* inFlight;
    std::atomic<int>* peak;
};

// ---- 具名协程体：所有外部状态经形参进入帧，绝不使用 [&]{...}() 临时闭包 ----

coroio::CoroTask<bool> writeChunk(coroio::EventLoop& loop,
                                  coroio::IAsyncProvider& provider,
                                  coroio::AsyncSemaphore& sem,
                                  std::string path,
                                  std::string data,
                                  std::atomic<int>* ok,
                                  std::atomic<int>* fail,
                                  std::atomic<int>* inFlight,
                                  std::atomic<int>* peak) {
    const std::size_t expected = data.size();

    // 限流：拿不到配额就挂进信号量等待队列，由 release() 转移许可后唤醒。
    co_await sem.acquire();

    const int current = inFlight->fetch_add(1, std::memory_order_relaxed) + 1;
    int observed = peak->load(std::memory_order_relaxed);
    while (current > observed &&
           !peak->compare_exchange_weak(observed, current, std::memory_order_relaxed)) {
    }

    std::size_t written = 0;
    try {
        // AsyncWrite 把 path/data 按值搬进操作状态；续延统一由 loop 恢复。
        written = co_await coroio::AsyncWrite(path, std::move(data), &provider, &loop);
    } catch (...) {
        inFlight->fetch_sub(1, std::memory_order_relaxed);
        sem.release();
        fail->fetch_add(1, std::memory_order_relaxed);
        co_return false;
    }

    inFlight->fetch_sub(1, std::memory_order_relaxed);
    sem.release();

    const bool good = (written == expected);
    if (good) {
        ok->fetch_add(1, std::memory_order_relaxed);
    } else {
        fail->fetch_add(1, std::memory_order_relaxed);
    }
    co_return good;
}

// ---- DAG 节点 ----

struct GenChunks : dagflow::DagTask {
    dagflow::DagStatus run(dagflow::RunContext& ctx) override {
        ChunkStore* store = ctx.param<ChunkStore>("chunks");
        if (store == nullptr) {
            return dagflow::DagStatus::fail("missing ChunkStore param");
        }
        store->chunks.clear();
        store->chunks.reserve(12);
        for (int i = 0; i < 12; ++i) {
            Chunk chunk;
            chunk.path = "integration_async_io_" + std::to_string(i) + ".tmp";
            chunk.data = std::string(128, static_cast<char>('A' + (i % 26)));
            store->chunks.push_back(std::move(chunk));
        }
        return dagflow::DagStatus::success();
    }
};

struct WriteShard : dagflow::DagTask {
    explicit WriteShard(int index) : m_index(index) {}

    dagflow::DagStatus run(dagflow::RunContext& ctx) override {
        ChunkStore* store = ctx.param<ChunkStore>("chunks");
        IoRuntime* io = ctx.param<IoRuntime>("io");
        if (store == nullptr || io == nullptr || store->chunks.size() != 12) {
            return dagflow::DagStatus::fail("invalid ChunkStore/IoRuntime");
        }

        // 每个写节点把本分片的 4 个 chunk 并发投递，12 个协程共同受限流 4 约束。
        coroio::EventLoop& shardLoop = io->group->loop(static_cast<std::size_t>(m_index));
        const int begin = m_index * 4;
        std::vector<coroio::CoroTask<bool>> tasks;
        tasks.reserve(4);
        for (int i = begin; i < begin + 4; ++i) {
            tasks.push_back(writeChunk(shardLoop, *io->provider, *io->sem,
                                       store->chunks[i].path, store->chunks[i].data,
                                       io->ok, io->fail, io->inFlight, io->peak));
            tasks.back().startOn(shardLoop);
        }

        // run() 内把所有任务收干净才返回，保证 EventLoop::stop() 时无挂起协程。
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        bool allDone = false;
        while (std::chrono::steady_clock::now() < deadline) {
            allDone = true;
            for (auto& task : tasks) {
                if (!task.done()) {
                    allDone = false;
                    break;
                }
            }
            if (allDone) {
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        if (!allDone) {
            return dagflow::DagStatus::fail("write shard timed out");
        }

        bool allGood = true;
        for (auto& task : tasks) {
            try {
                if (!task.get()) {
                    allGood = false;
                }
            } catch (...) {
                allGood = false;
            }
        }
        if (!allGood) {
            return dagflow::DagStatus::fail("write shard has failed chunks");
        }
        return dagflow::DagStatus::success();
    }

private:
    int m_index;
};

struct VerifyFiles : dagflow::DagTask {
    dagflow::DagStatus run(dagflow::RunContext& ctx) override {
        ChunkStore* store = ctx.param<ChunkStore>("chunks");
        IoRuntime* io = ctx.param<IoRuntime>("io");
        if (store == nullptr || io == nullptr) {
            return dagflow::DagStatus::fail("missing params in VerifyFiles");
        }
        if (store->chunks.size() != 12) {
            return dagflow::DagStatus::fail("unexpected chunk count");
        }

        for (const Chunk& chunk : store->chunks) {
            std::ifstream in(chunk.path, std::ios::binary);
            if (!in) {
                return dagflow::DagStatus::fail("cannot open: " + chunk.path);
            }
            const std::string content{std::istreambuf_iterator<char>(in),
                                      std::istreambuf_iterator<char>()};
            if (content != chunk.data) {
                return dagflow::DagStatus::fail("content mismatch: " + chunk.path);
            }
        }
        if (io->ok->load(std::memory_order_relaxed) != 12 ||
            io->fail->load(std::memory_order_relaxed) != 0 ||
            io->inFlight->load(std::memory_order_relaxed) != 0) {
            return dagflow::DagStatus::fail("coroio counters mismatch");
        }
        return dagflow::DagStatus::success();
    }
};

}  // namespace

int main() {
    std::atomic<int> ok{0};
    std::atomic<int> fail{0};
    std::atomic<int> inFlight{0};
    std::atomic<int> peak{0};

    coroio::EventLoopGroup reactors(3);
    reactors.start();
    std::vector<std::size_t> resumedBefore = reactors.resumedCounts();

    // 执行侧：独立的 IO 线程池，协程后端走这里（与 DAG 计算池彻底分离）。
    ThreadPoolConfig ioCfg = ThreadPoolConfig::IoBound();
    ioCfg.MinThreadCount(4).MaxThreadCount(4);
    ThreadPool ioPool(ioCfg);
    coroio::ThreadPoolProvider ioProvider(ioPool);
    coroio::AsyncSemaphore sem(4, &reactors.loop(0));  // 限流上限 4；等待者仍回各自 shard

    // 编排侧：DAG 自带 CpuBound() 计算池；至少 3 线程以体现 3 个写分片并行。
    ThreadPoolConfig cpuCfg = ThreadPoolConfig::CpuBound();
    cpuCfg.MinThreadCount(3).MaxThreadCount(4);
    dagflow::DagPipeline pipeline(cpuCfg);

    ChunkStore* store = pipeline.createParam<ChunkStore>("chunks");
    pipeline.createParam<IoRuntime>("io", &reactors, &ioProvider, &sem,
                                    &ok, &fail, &inFlight, &peak);

    dagflow::TimingRecorder recorder;
    pipeline.addInterceptor(recorder.interceptor());

    auto* gen = pipeline.addTask<GenChunks>({}, "GenChunks");
    auto* w0 = pipeline.addTask<WriteShard>({gen}, "WriteShard#0", 0);
    auto* w1 = pipeline.addTask<WriteShard>({gen}, "WriteShard#1", 1);
    auto* w2 = pipeline.addTask<WriteShard>({gen}, "WriteShard#2", 2);
    pipeline.addTask<VerifyFiles>({w0, w1, w2}, "VerifyFiles");

    const dagflow::DagStatus status = pipeline.execute(dagflow::ScheduleMode::Wave);
    const dagflow::DagReport report = pipeline.lastReport();
    const ThreadPoolStatistics ioStats = ioPool.GetStatistics();

    std::ostringstream dot;
    const dagflow::PerfMap perf = recorder.snapshot();
    dagflow::DagDump::toDot(pipeline.tasks(), dot, &perf);

    std::printf("integration_async_io: dag=%s msg=%s\n",
                status.isOK() ? "OK" : "FAIL",
                status.message().empty() ? "-" : status.message().c_str());
    std::printf("integration_async_io: tasks started=%zu completed=%zu failed=%zu "
                "max_parallelism=%zu\n",
                report.started, report.completed, report.failed, report.maxParallelism);
    const std::vector<std::size_t> resumedAfter = reactors.resumedCounts();
    std::size_t resumedDelta = 0;
    for (std::size_t i = 0; i < resumedAfter.size(); ++i) {
        resumedDelta += resumedAfter[i] - (i < resumedBefore.size() ? resumedBefore[i] : 0);
    }
    std::printf("integration_async_io: ok=%d fail=%d peak_inflight=%d io_submitted=%zu "
                "reactor_resumed=%zu shards=%zu\n",
                ok.load(std::memory_order_relaxed),
                fail.load(std::memory_order_relaxed),
                peak.load(std::memory_order_relaxed),
                ioStats.submitted,
                resumedDelta,
                reactors.shardCount());

    bool pass = true;
    auto expect = [&pass](bool condition, const char* what) {
        if (!condition) {
            std::printf("[FAIL] %s\n", what);
            pass = false;
        }
    };
    expect(status.isOK(), "dag status must be OK");
    expect(report.started == 5, "5 tasks must start");
    expect(report.completed == 5, "5 tasks must complete");
    expect(report.failed == 0, "no task may fail");
    expect(report.maxParallelism >= 2, "write shards must run in parallel");
    expect(ok.load(std::memory_order_relaxed) == 12, "12 chunks must be written");
    expect(fail.load(std::memory_order_relaxed) == 0, "no chunk may fail");
    expect(inFlight.load(std::memory_order_relaxed) == 0, "no in-flight chunk may leak");
    const int observedPeak = peak.load(std::memory_order_relaxed);
    expect(observedPeak >= 1 && observedPeak <= 4, "peak in-flight must respect limit 4");
    expect(observedPeak == 4, "limit 4 must actually be reached");
    expect(ioStats.submitted >= 12, "io pool must receive the write jobs");
    expect(resumedDelta > 0, "reactors must resume continuations");
    for (std::size_t i = 0; i < resumedAfter.size(); ++i) {
        expect(resumedAfter[i] > (i < resumedBefore.size() ? resumedBefore[i] : 0),
               "every shard must resume continuations");
    }
    expect(!dot.str().empty(), "DOT graph with perf annotations must be produced");

    // 清理落盘文件（VerifyFiles 已逐一比对内容）。
    if (store != nullptr) {
        for (const Chunk& chunk : store->chunks) {
            std::remove(chunk.path.c_str());
        }
    }

    ioPool.Flush();
    reactors.stop();
    std::printf("--- dag graph (dot) ---\n%s", dot.str().c_str());
    std::printf("integration_async_io: %s\n", pass ? "PASS" : "FAIL");
    return pass ? 0 : 1;
}
