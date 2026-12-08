// dagflow 的 gtest 用例，用例名与目的严格对应 doc/TESTS.md 第3节。
// 只使用经典 gtest 宏，兼容老版本 gtest（1.7）。

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <future>
#include <memory>
#include <mutex>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "dagflow/DagFlow.h"

namespace {

ThreadPoolConfig dagflowTestConfig() {
    ThreadPoolConfig cfg;
    cfg.MinThreadCount(2).MaxThreadCount(4);
    return cfg;
}

// 执行顺序记录器：所有异步写入都在锁内完成。
struct Probe {
    mutable std::mutex mutex;
    std::vector<std::string> order;

    void record(const std::string& item) {
        std::lock_guard<std::mutex> lock(mutex);
        order.push_back(item);
    }

    void clear() {
        std::lock_guard<std::mutex> lock(mutex);
        order.clear();
    }

    std::size_t size() const {
        std::lock_guard<std::mutex> lock(mutex);
        return order.size();
    }

    int indexOf(const std::string& item) const {
        std::lock_guard<std::mutex> lock(mutex);
        for (std::size_t i = 0; i < order.size(); ++i) {
            if (order[i] == item) {
                return static_cast<int>(i);
            }
        }
        return -1;
    }

    bool at(std::size_t index, const std::string& item) const {
        std::lock_guard<std::mutex> lock(mutex);
        return index < order.size() && order[index] == item;
    }
};

// 通用计数任务：用指针传递共享状态，不在异步闭包里捕获引用。
struct WorkTask : dagflow::DagTask {
    WorkTask(Probe* probe, std::atomic<int>* counter, int sleepMs = 0, bool fail = false)
        : m_probe(probe), m_counter(counter), m_sleepMs(sleepMs), m_fail(fail) {}

    dagflow::DagStatus run(dagflow::RunContext&) override {
        if (m_sleepMs > 0) {
            std::this_thread::sleep_for(std::chrono::milliseconds(m_sleepMs));
        }
        if (m_probe != nullptr) {
            m_probe->record(name());
        }
        if (m_counter != nullptr) {
            m_counter->fetch_add(1, std::memory_order_relaxed);
        }
        if (m_fail) {
            return dagflow::DagStatus::fail("intentional failure");
        }
        return dagflow::DagStatus::success();
    }

    Probe* m_probe;
    std::atomic<int>* m_counter;
    int m_sleepMs;
    bool m_fail;
};

struct ThrowTask : dagflow::DagTask {
    ThrowTask(bool* shouldThrow, std::atomic<int>* counter)
        : m_shouldThrow(shouldThrow), m_counter(counter) {}

    dagflow::DagStatus run(dagflow::RunContext&) override {
        if (*m_shouldThrow) {
            throw std::runtime_error("task threw");
        }
        m_counter->fetch_add(1, std::memory_order_relaxed);
        return dagflow::DagStatus::success();
    }

    bool* m_shouldThrow;
    std::atomic<int>* m_counter;
};

struct ParamReadTask : dagflow::DagTask {
    ParamReadTask(int* missFlag, int* hitFlag, double* value)
        : m_missFlag(missFlag), m_hitFlag(hitFlag), m_value(value) {}

    dagflow::DagStatus run(dagflow::RunContext& ctx) override {
        const int* wrong = ctx.param<int>("shared");
        const double* right = ctx.param<double>("shared");
        *m_missFlag = (wrong == nullptr) ? 1 : 0;
        *m_hitFlag = (right == nullptr) ? 0 : 1;
        *m_value = (right == nullptr) ? -1.0 : *right;
        return dagflow::DagStatus::success();
    }

    int* m_missFlag;
    int* m_hitFlag;
    double* m_value;
};

struct FixedChoice : dagflow::ChoiceTask {
    explicit FixedChoice(std::size_t* index) : m_index(index) {}

    std::size_t select(const dagflow::RunContext&, std::size_t) const override {
        return *m_index;
    }

    std::size_t* m_index;
};

struct CancelTask : dagflow::DagTask {
    CancelTask(dagflow::DagPipeline* pipeline, std::atomic<int>* counter,
               std::atomic<bool>* cancelOnce)
        : m_pipeline(pipeline), m_counter(counter), m_cancelOnce(cancelOnce) {}

    dagflow::DagStatus run(dagflow::RunContext&) override {
        m_counter->fetch_add(1, std::memory_order_relaxed);
        if (m_cancelOnce->exchange(false, std::memory_order_acq_rel)) {
            m_pipeline->cancel();
        }
        return dagflow::DagStatus::success();
    }

    dagflow::DagPipeline* m_pipeline;
    std::atomic<int>* m_counter;
    std::atomic<bool>* m_cancelOnce;
};

struct YieldTask : dagflow::DagTask {
    YieldTask(dagflow::DagPipeline* pipeline, std::atomic<int>* counter,
              std::atomic<bool>* yielded)
        : m_pipeline(pipeline), m_counter(counter), m_yielded(yielded) {}

    dagflow::DagStatus run(dagflow::RunContext&) override {
        m_counter->fetch_add(1, std::memory_order_relaxed);
        m_yielded->store(true, std::memory_order_release);
        m_pipeline->yield();
        return dagflow::DagStatus::success();
    }

    dagflow::DagPipeline* m_pipeline;
    std::atomic<int>* m_counter;
    std::atomic<bool>* m_yielded;
};

struct CooperativeHoldTask : dagflow::DagTask {
    CooperativeHoldTask(std::atomic<int>* counter, std::atomic<bool>* started, bool* sawCancel)
        : m_counter(counter), m_started(started), m_sawCancel(sawCancel) {}

    dagflow::DagStatus run(dagflow::RunContext& ctx) override {
        m_counter->fetch_add(1, std::memory_order_relaxed);
        m_started->store(true, std::memory_order_release);
        while (!ctx.cancelled()) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        *m_sawCancel = true;
        return dagflow::DagStatus::success();
    }

    std::atomic<int>* m_counter;
    std::atomic<bool>* m_started;
    bool* m_sawCancel;
};

struct BarrierFeeder : dagflow::DagTask {
    BarrierFeeder(dagflow::BarrierTask* barrier, std::atomic<int>* participants, Probe* probe)
        : m_barrier(barrier), m_participants(participants), m_probe(probe) {}

    dagflow::DagStatus run(dagflow::RunContext& ctx) override {
        // attachAsync 内部把 lambda 按值搬到独立线程；只捕获指针。
        for (int i = 0; i < 3; ++i) {
            m_barrier->attachAsync(ctx, [participants = m_participants, probe = m_probe]() {
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
                participants->fetch_add(1, std::memory_order_relaxed);
                probe->record("participant");
            });
        }
        return dagflow::DagStatus::success();
    }

    dagflow::BarrierTask* m_barrier;
    std::atomic<int>* m_participants;
    Probe* m_probe;
};

struct VerifyTask : dagflow::DagTask {
    VerifyTask(std::atomic<int>* participants, bool* ok)
        : m_participants(participants), m_ok(ok) {}

    dagflow::DagStatus run(dagflow::RunContext&) override {
        *m_ok = (m_participants->load(std::memory_order_relaxed) == 3);
        return dagflow::DagStatus::success();
    }

    std::atomic<int>* m_participants;
    bool* m_ok;
};

struct TickJob : dagflow::PeriodicJob {
    explicit TickJob(std::atomic<int>* ticks) : m_ticks(ticks) {}

    void tick() override { m_ticks->fetch_add(1, std::memory_order_relaxed); }

    std::atomic<int>* m_ticks;
};

template <class Predicate>
bool waitUntil(Predicate pred, int timeoutMs) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeoutMs);
    while (!pred()) {
        if (std::chrono::steady_clock::now() >= deadline) {
            return false;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
    return true;
}

int64_t elapsedMs(std::chrono::steady_clock::time_point begin) {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::steady_clock::now() - begin)
        .count();
}

bool contains(const std::string& text, const std::string& part) {
    return text.find(part) != std::string::npos;
}

}  // namespace

// ---------------------------------------------------------------------------
// DagFlowTest（核心语义）
// ---------------------------------------------------------------------------

TEST(DagFlowTest, DiamondExecutesInDependencyOrder) {
    Probe probe;
    std::atomic<int> ca{0}, cb{0}, cc{0}, cd{0};
    dagflow::DagPipeline pipeline(dagflowTestConfig());

    auto* a = pipeline.addTask<WorkTask>({}, "a", &probe, &ca);
    auto* b = pipeline.addTask<WorkTask>({a}, "b", &probe, &cb);
    auto* c = pipeline.addTask<WorkTask>({a}, "c", &probe, &cc);
    auto* d = pipeline.addTask<WorkTask>({b, c}, "d", &probe, &cd);
    (void)d;

    dagflow::DagStatus status = pipeline.execute(dagflow::ScheduleMode::Wave);

    EXPECT_TRUE(status.isOK());
    EXPECT_EQ(1, ca.load());
    EXPECT_EQ(1, cb.load());
    EXPECT_EQ(1, cc.load());
    EXPECT_EQ(1, cd.load());
    ASSERT_EQ(4u, probe.size());
    EXPECT_EQ(0, probe.indexOf("a"));
    EXPECT_EQ(3, probe.indexOf("d"));
    EXPECT_LT(probe.indexOf("a"), probe.indexOf("b"));
    EXPECT_LT(probe.indexOf("a"), probe.indexOf("c"));
    EXPECT_LT(probe.indexOf("b"), probe.indexOf("d"));
    EXPECT_LT(probe.indexOf("c"), probe.indexOf("d"));
}

TEST(DagFlowTest, BothEngineModesProduceSameCompletion) {
    Probe probe;
    std::atomic<int> ca{0}, cb{0}, cc{0}, cd{0};
    dagflow::DagPipeline pipeline(dagflowTestConfig());

    auto* a = pipeline.addTask<WorkTask>({}, "a", &probe, &ca);
    auto* b = pipeline.addTask<WorkTask>({a}, "b", &probe, &cb);
    auto* c = pipeline.addTask<WorkTask>({a}, "c", &probe, &cc);
    pipeline.addTask<WorkTask>({b, c}, "d", &probe, &cd);

    const dagflow::DagStatus wave = pipeline.execute(dagflow::ScheduleMode::Wave);
    const dagflow::DagReport waveReport = pipeline.lastReport();

    probe.clear();
    ca = 0;
    cb = 0;
    cc = 0;
    cd = 0;
    const dagflow::DagStatus dynamic = pipeline.execute(dagflow::ScheduleMode::Dynamic);
    const dagflow::DagReport dynamicReport = pipeline.lastReport();

    EXPECT_TRUE(wave.isOK());
    EXPECT_TRUE(dynamic.isOK());
    EXPECT_EQ(waveReport.started, dynamicReport.started);
    EXPECT_EQ(waveReport.completed, dynamicReport.completed);
    EXPECT_EQ(waveReport.failed, dynamicReport.failed);
    EXPECT_EQ(waveReport.skipped, dynamicReport.skipped);
    EXPECT_EQ(waveReport.maxParallelism, dynamicReport.maxParallelism);
    EXPECT_EQ(4u, dynamicReport.completed);
    EXPECT_EQ(4u, probe.size());
    EXPECT_EQ(1, ca.load());
    EXPECT_EQ(1, cb.load());
    EXPECT_EQ(1, cc.load());
    EXPECT_EQ(1, cd.load());
    EXPECT_LE(probe.indexOf("a"), probe.indexOf("b"));
    EXPECT_LE(probe.indexOf("a"), probe.indexOf("c"));
    EXPECT_LE(probe.indexOf("b"), probe.indexOf("d"));
    EXPECT_LE(probe.indexOf("c"), probe.indexOf("d"));
}

TEST(DagFlowTest, SharedParamTypedLookup) {
    dagflow::DagPipeline pipeline(dagflowTestConfig());
    pipeline.createParam<int>("shared", 7);
    pipeline.createParam<double>("shared", 2.5);

    EXPECT_EQ(nullptr, pipeline.params().find<int>("shared"));
    ASSERT_NE(nullptr, pipeline.params().find<double>("shared"));
    EXPECT_DOUBLE_EQ(2.5, *pipeline.params().find<double>("shared"));

    int missFlag = 0;
    int hitFlag = 0;
    double value = -1.0;
    pipeline.addTask<ParamReadTask>({}, "reader", &missFlag, &hitFlag, &value);

    EXPECT_TRUE(pipeline.execute().isOK());
    EXPECT_EQ(1, missFlag);
    EXPECT_EQ(1, hitFlag);
    EXPECT_DOUBLE_EQ(2.5, value);
}

TEST(DagFlowTest, FailurePropagatesAndSkipsDownstream) {
    Probe probe;
    std::atomic<int> ca{0}, cb{0}, cc{0};
    dagflow::DagPipeline pipeline(dagflowTestConfig());

    auto* a = pipeline.addTask<WorkTask>({}, "a", &probe, &ca, 0, true);
    auto* b = pipeline.addTask<WorkTask>({a}, "b", &probe, &cb);
    pipeline.addTask<WorkTask>({b}, "c", &probe, &cc);

    dagflow::DagStatus status = pipeline.execute(dagflow::ScheduleMode::Wave);

    EXPECT_FALSE(status.isOK());
    EXPECT_EQ(1, ca.load());
    EXPECT_EQ(0, cb.load());
    EXPECT_EQ(0, cc.load());
    EXPECT_GE(pipeline.lastReport().skipped, 2u);
    EXPECT_EQ(1u, pipeline.lastReport().completed);
}

TEST(DagFlowTest, ExceptionInTaskIsIsolated) {
    bool shouldThrow = true;
    std::atomic<int> throwCount{0};
    std::atomic<int> peerCount{0};
    dagflow::DagPipeline pipeline(dagflowTestConfig());

    pipeline.addTask<ThrowTask>({}, "thrower", &shouldThrow, &throwCount);
    pipeline.addTask<WorkTask>({}, "peer", nullptr, &peerCount);

    dagflow::DagStatus first = pipeline.execute(dagflow::ScheduleMode::Wave);
    EXPECT_FALSE(first.isOK());
    EXPECT_EQ(0, throwCount.load());
    EXPECT_EQ(1u, pipeline.lastReport().failed);

    shouldThrow = false;
    peerCount = 0;
    dagflow::DagStatus second = pipeline.execute(dagflow::ScheduleMode::Wave);
    EXPECT_TRUE(second.isOK());
    EXPECT_EQ(1, throwCount.load());
    EXPECT_EQ(1, peerCount.load());
    EXPECT_EQ(2u, pipeline.lastReport().completed);

    std::atomic<int> poolRuns{0};
    std::atomic<int>* pPoolRuns = &poolRuns;
    auto* poolPtr = &pipeline.pool();
    std::future<void> f = poolPtr->SubmitJob([pPoolRuns]() {
        pPoolRuns->fetch_add(1, std::memory_order_relaxed);
    });
    f.get();
    EXPECT_EQ(1, poolRuns.load());
}

TEST(DagFlowTest, GroupRunsChildrenAsSubDag) {
    Probe probe;
    std::atomic<int> c1{0}, c2{0};
    dagflow::DagPipeline pipeline(dagflowTestConfig());

    auto* group = pipeline.addTask<dagflow::TaskGroup>({}, "group");
    group->addChild<WorkTask>({}, "g1", &probe, &c1);
    group->addChild<WorkTask>({}, "g2", &probe, &c2);

    dagflow::DagStatus status = pipeline.execute(dagflow::ScheduleMode::Wave);

    EXPECT_TRUE(status.isOK());
    EXPECT_EQ(1, c1.load());
    EXPECT_EQ(1, c2.load());
    EXPECT_EQ(3u, pipeline.lastReport().started);
    EXPECT_EQ(3u, pipeline.lastReport().completed);
}

TEST(DagFlowTest, GroupInnerDependencyRespected) {
    Probe probe;
    std::atomic<int> c1{0}, c2{0};
    dagflow::DagPipeline pipeline(dagflowTestConfig());

    auto* group = pipeline.addTask<dagflow::TaskGroup>({}, "group");
    auto* first = group->addChild<WorkTask>({}, "inner_a", &probe, &c1);
    group->addChild<WorkTask>({first}, "inner_b", &probe, &c2);

    dagflow::DagStatus status = pipeline.execute(dagflow::ScheduleMode::Wave);

    EXPECT_TRUE(status.isOK());
    EXPECT_EQ(1, c1.load());
    EXPECT_EQ(1, c2.load());
    ASSERT_EQ(2u, probe.size());
    EXPECT_EQ(0, probe.indexOf("inner_a"));
    EXPECT_EQ(1, probe.indexOf("inner_b"));
}

TEST(DagFlowTest, ChoiceSelectsExactlyOne) {
    Probe probe;
    std::atomic<int> c0{0}, c1{0}, c2{0};
    std::size_t index = 1;
    dagflow::DagPipeline pipeline(dagflowTestConfig());

    auto* choice = pipeline.addTask<FixedChoice>({}, "choice", &index);
    choice->addChild<WorkTask>({}, "pick0", &probe, &c0);
    choice->addChild<WorkTask>({}, "pick1", &probe, &c1);
    choice->addChild<WorkTask>({}, "pick2", &probe, &c2);

    dagflow::DagStatus status = pipeline.execute(dagflow::ScheduleMode::Wave);

    EXPECT_TRUE(status.isOK());
    EXPECT_EQ(0, c0.load());
    EXPECT_EQ(1, c1.load());
    EXPECT_EQ(0, c2.load());
    EXPECT_EQ(1u, probe.size());
    EXPECT_TRUE(probe.at(0, "pick1"));
}

TEST(DagFlowTest, PredicateRunsMatchedOnly) {
    Probe probe;
    std::atomic<int> c0{0}, c1{0}, c2{0};
    bool yes = true;
    bool no = false;
    bool* pYes = &yes;
    bool* pNo = &no;
    dagflow::DagPipeline pipeline(dagflowTestConfig());

    auto* predicate = pipeline.addTask<dagflow::PredicateTask>({}, "predicate");
    predicate->addMatched<WorkTask>([pYes](const dagflow::RunContext&) { return *pYes; },
                                    {}, "hit", &probe, &c0);
    predicate->addMatched<WorkTask>([pNo](const dagflow::RunContext&) { return *pNo; },
                                    {}, "miss1", &probe, &c1);
    predicate->addMatched<WorkTask>([pNo](const dagflow::RunContext&) { return *pNo; },
                                    {}, "miss2", &probe, &c2);

    dagflow::DagStatus status = pipeline.execute(dagflow::ScheduleMode::Wave);

    EXPECT_TRUE(status.isOK());
    EXPECT_EQ(1, c0.load());
    EXPECT_EQ(0, c1.load());
    EXPECT_EQ(0, c2.load());
    EXPECT_GE(pipeline.lastReport().skipped, 2u);
}

TEST(DagFlowTest, SomeReturnsAfterThreshold) {
    Probe probe;
    std::atomic<int> c0{0}, c1{0}, c2{0}, c3{0};
    dagflow::DagPipeline pipeline(dagflowTestConfig());

    auto* some = pipeline.addTask<dagflow::SomeTask>({}, "some");
    some->setThreshold(2);
    some->addChild<WorkTask>({}, "fast1", &probe, &c0, 30);
    some->addChild<WorkTask>({}, "fast2", &probe, &c1, 60);
    some->addChild<WorkTask>({}, "slow1", &probe, &c2, 900);
    some->addChild<WorkTask>({}, "slow2", &probe, &c3, 950);

    const auto begin = std::chrono::steady_clock::now();
    dagflow::DagStatus status = pipeline.execute(dagflow::ScheduleMode::Wave);
    const int64_t cost = elapsedMs(begin);

    EXPECT_TRUE(status.isOK());
    EXPECT_LT(cost, 500);
    EXPECT_TRUE(waitUntil([&c0, &c1, &c2, &c3]() {
        return c0.load() == 1 && c1.load() == 1 && c2.load() == 1 && c3.load() == 1;
    }, 2500));
}

TEST(DagFlowTest, InterceptorsWrapEveryTask) {
    std::atomic<int> before{0};
    std::atomic<int> after{0};
    std::atomic<int>* pBefore = &before;
    std::atomic<int>* pAfter = &after;
    dagflow::DagPipeline pipeline(dagflowTestConfig());

    dagflow::TaskInterceptor interceptor;
    interceptor.beforeRun = [pBefore](const dagflow::DagTask&) {
        pBefore->fetch_add(1, std::memory_order_relaxed);
    };
    interceptor.afterRun = [pAfter](const dagflow::DagTask&, const dagflow::DagStatus&) {
        pAfter->fetch_add(1, std::memory_order_relaxed);
    };
    pipeline.addInterceptor(interceptor);

    auto* a = pipeline.addTask<WorkTask>({}, "i1", nullptr, nullptr);
    auto* b = pipeline.addTask<WorkTask>({a}, "i2", nullptr, nullptr);
    pipeline.addTask<WorkTask>({b}, "i3", nullptr, nullptr);

    dagflow::DagStatus status = pipeline.execute(dagflow::ScheduleMode::Wave);

    EXPECT_TRUE(status.isOK());
    EXPECT_EQ(3, before.load());
    EXPECT_EQ(3, after.load());
    EXPECT_EQ(3u, pipeline.lastReport().started);
}

TEST(DagFlowTest, ReportCallbackReceivesStats) {
    int calls = 0;
    int code = -99;
    std::size_t completed = 0;
    int* pCalls = &calls;
    int* pCode = &code;
    std::size_t* pCompleted = &completed;
    dagflow::DagPipeline pipeline(dagflowTestConfig());
    dagflow::DagPipeline* pPipeline = &pipeline;

    pipeline.setReportCallback([pCalls, pCode, pCompleted, pPipeline](const dagflow::DagStatus& s) {
        ++*pCalls;
        *pCode = s.code();
        *pCompleted = pPipeline->lastReport().completed;
    });

    auto* a = pipeline.addTask<WorkTask>({}, "r1", nullptr, nullptr);
    pipeline.addTask<WorkTask>({a}, "r2", nullptr, nullptr);
    pipeline.addTask<WorkTask>({}, "r3", nullptr, nullptr);

    dagflow::DagStatus status = pipeline.execute(dagflow::ScheduleMode::Wave);

    EXPECT_TRUE(status.isOK());
    EXPECT_EQ(1, calls);
    EXPECT_EQ(0, code);
    EXPECT_EQ(3u, completed);
    EXPECT_EQ(completed, pipeline.lastReport().completed);
}

TEST(DagFlowTest, PoolStatisticsPassThrough) {
    std::atomic<int> c0{0}, c1{0}, c2{0};
    dagflow::DagPipeline pipeline(dagflowTestConfig());

    auto* a = pipeline.addTask<WorkTask>({}, "s1", nullptr, &c0);
    auto* b = pipeline.addTask<WorkTask>({a}, "s2", nullptr, &c1);
    pipeline.addTask<WorkTask>({b}, "s3", nullptr, &c2);

    dagflow::DagStatus status = pipeline.execute(dagflow::ScheduleMode::Wave);

    EXPECT_TRUE(status.isOK());
    EXPECT_EQ(1, c0.load());
    EXPECT_EQ(1, c1.load());
    EXPECT_EQ(1, c2.load());
    // 统计在任务 future 完成之后由 OnTaskFinished 累加，execute() 返回时
    // 最后一笔可能尚未落账；轮询到与图级报告一致再断言（CHANGELOG §4）。
    const std::size_t graphCompleted = pipeline.lastReport().completed;
    EXPECT_TRUE(waitUntil([&pipeline, graphCompleted]() {
        return pipeline.poolStatistics().completed >= graphCompleted;
    }, 2000));
    const ThreadPoolStatistics stats = pipeline.poolStatistics();
    EXPECT_GE(stats.submitted, 3u);
    EXPECT_GE(stats.completed, 3u);
    EXPECT_GE(stats.completed, graphCompleted);
}

TEST(DagFlowTest, MaxParallelismAnalysis) {
    std::atomic<int> ca{0}, cb{0}, cc{0}, cd{0};
    dagflow::DagPipeline pipeline(dagflowTestConfig());

    auto* a = pipeline.addTask<WorkTask>({}, "a", nullptr, &ca);
    auto* b = pipeline.addTask<WorkTask>({a}, "b", nullptr, &cb);
    auto* c = pipeline.addTask<WorkTask>({a}, "c", nullptr, &cc);
    pipeline.addTask<WorkTask>({b, c}, "d", nullptr, &cd);

    dagflow::DagStatus status = pipeline.execute(dagflow::ScheduleMode::Wave);

    EXPECT_TRUE(status.isOK());
    EXPECT_EQ(2u, pipeline.lastReport().maxParallelism);
}

TEST(DagFlowTest, CycleDetected) {
    dagflow::DagPipeline pipeline(dagflowTestConfig());
    auto* a = pipeline.addTask<WorkTask>({}, "cycle_a", nullptr, nullptr);
    auto* b = pipeline.addTask<WorkTask>({}, "cycle_b", nullptr, nullptr);
    a->addPredecessor(b);
    b->addPredecessor(a);

    dagflow::DagStatus status = pipeline.execute(dagflow::ScheduleMode::Wave);

    EXPECT_FALSE(status.isOK());
    EXPECT_TRUE(contains(status.message(), "cycle"));
}

TEST(DagFlowTest, UnregisteredDependencyDetected) {
    dagflow::DagPipeline other(dagflowTestConfig());
    dagflow::DagTask* outsider = other.addTask<WorkTask>({}, "outsider", nullptr, nullptr);

    dagflow::DagPipeline pipeline(dagflowTestConfig());
    pipeline.addTask<WorkTask>({outsider}, "dependent", nullptr, nullptr);

    dagflow::DagStatus status = pipeline.execute(dagflow::ScheduleMode::Wave);

    EXPECT_FALSE(status.isOK());
    EXPECT_TRUE(contains(status.message(), "unregistered"));
}

TEST(DagFlowTest, BarrierWaitsAsyncWorks) {
    Probe probe;
    std::atomic<int> participants{0};
    bool verified = false;
    dagflow::DagPipeline pipeline(dagflowTestConfig());

    auto* barrier = pipeline.addTask<dagflow::BarrierTask>({}, "barrier");
    auto* feeder = pipeline.addTask<BarrierFeeder>({}, "feeder", barrier, &participants, &probe);
    auto* verify = pipeline.addTask<VerifyTask>({}, "verify", &participants, &verified);
    // feeder 先投递三个异步参与者，barrier 等齐后再放行 verify。
    barrier->addPredecessor(feeder);
    verify->addPredecessor(barrier);

    dagflow::DagStatus status = pipeline.execute(dagflow::ScheduleMode::Wave);

    EXPECT_TRUE(status.isOK());
    EXPECT_EQ(3, participants.load());
    EXPECT_TRUE(verified);
    EXPECT_EQ(3u, pipeline.lastReport().completed);
    EXPECT_GE(probe.size(), 3u);
}

TEST(DagFlowTest, MessageQueueAndTopic) {
    dagflow::MessageQueue<int> queue;
    queue.push(1);
    queue.emplace(2);
    EXPECT_EQ(2u, queue.size());

    int value = 0;
    ASSERT_TRUE(queue.tryPop(value));
    EXPECT_EQ(1, value);
    ASSERT_TRUE(queue.tryPop(value));
    EXPECT_EQ(2, value);
    EXPECT_FALSE(queue.tryPop(value));
    EXPECT_TRUE(queue.empty());

    auto first = dagflow::topicQueue<int>("dagflow_test_topic_20261205");
    auto second = dagflow::topicQueue<int>("dagflow_test_topic_20261205");
    ASSERT_EQ(first, second);
    first->push(42);
    int topicValue = 0;
    ASSERT_TRUE(second->tryPop(topicValue));
    EXPECT_EQ(42, topicValue);
}

TEST(DagFlowTest, PeriodicJobTicksDuringExecute) {
    std::atomic<int> ticks{0};
    dagflow::DagPipeline pipeline(dagflowTestConfig());

    TickJob* job = pipeline.addPeriodicJob<TickJob>(&ticks);
    job->setInterval(std::chrono::milliseconds(2));
    pipeline.addTask<WorkTask>({}, "busy", nullptr, nullptr, 300);

    dagflow::DagStatus status = pipeline.execute(dagflow::ScheduleMode::Wave);

    EXPECT_TRUE(status.isOK());
    EXPECT_GE(ticks.load(), 10);
    EXPECT_FALSE(job->running());
}

// ---------------------------------------------------------------------------
// DagFlowTimeoutTest（元素级超时三策略，全部显式传策略）
// ---------------------------------------------------------------------------

TEST(DagFlowTimeoutTest, AsErrorStopsGraph) {
    Probe probe;
    std::atomic<int> slow{0};
    std::atomic<int> downstream{0};
    dagflow::DagPipeline pipeline(dagflowTestConfig());

    auto* timed = pipeline.addTask<WorkTask>({}, "timed", &probe, &slow, 300);
    timed->setTimeout(30, dagflow::TimeoutStrategy::AsError);
    pipeline.addTask<WorkTask>({timed}, "after", &probe, &downstream);

    dagflow::DagStatus status = pipeline.execute(dagflow::ScheduleMode::Wave);

    EXPECT_FALSE(status.isOK());
    EXPECT_TRUE(contains(status.message(), "timed out"));
    EXPECT_EQ(0, downstream.load());
    EXPECT_GE(pipeline.lastReport().skipped, 1u);
}

TEST(DagFlowTimeoutTest, HoldByPipelineWaitsForCompletion) {
    Probe probe;
    std::atomic<int> slow{0};
    dagflow::DagPipeline pipeline(dagflowTestConfig());

    auto* timed = pipeline.addTask<WorkTask>({}, "hold", &probe, &slow, 300);
    timed->setTimeout(30, dagflow::TimeoutStrategy::HoldByPipeline);

    const auto begin = std::chrono::steady_clock::now();
    dagflow::DagStatus status = pipeline.execute(dagflow::ScheduleMode::Wave);
    const int64_t cost = elapsedMs(begin);

    EXPECT_TRUE(status.isOK());
    EXPECT_GE(cost, 280);
    EXPECT_LT(cost, 2000);
    EXPECT_EQ(1, slow.load());
    EXPECT_EQ(1u, pipeline.lastReport().completed);
}

TEST(DagFlowTimeoutTest, NoHoldReturnsFast) {
    Probe probe;
    std::atomic<int> slow{0};
    dagflow::DagPipeline pipeline(dagflowTestConfig());

    auto* timed = pipeline.addTask<WorkTask>({}, "nohold", &probe, &slow, 300);
    timed->setTimeout(30, dagflow::TimeoutStrategy::NoHold);

    const auto begin = std::chrono::steady_clock::now();
    dagflow::DagStatus status = pipeline.execute(dagflow::ScheduleMode::Wave);
    const int64_t cost = elapsedMs(begin);

    EXPECT_TRUE(status.isOK());
    EXPECT_LT(cost, 250);
    EXPECT_EQ(0u, pipeline.lastReport().completed);
    EXPECT_TRUE(waitUntil([&slow]() { return slow.load() == 1; }, 2000));
}

// ---------------------------------------------------------------------------
// DagFlowControlTest（运行控制）
// ---------------------------------------------------------------------------

TEST(DagFlowControlTest, CancelStopsScheduling) {
    std::atomic<int> ca{0}, cb{0};
    std::atomic<bool> cancelOnce{true};
    dagflow::DagPipeline pipeline(dagflowTestConfig());
    dagflow::DagPipeline* pPipeline = &pipeline;

    auto* a = pipeline.addTask<CancelTask>({}, "cancel_task", pPipeline, &ca, &cancelOnce);
    pipeline.addTask<WorkTask>({a}, "after_cancel", nullptr, &cb);

    dagflow::DagStatus cancelled = pipeline.execute(dagflow::ScheduleMode::Wave);
    EXPECT_EQ(-2, cancelled.code());
    EXPECT_EQ(1, ca.load());
    EXPECT_EQ(0, cb.load());
    EXPECT_GE(pipeline.lastReport().skipped, 1u);
    EXPECT_TRUE(pipeline.isCancelled());

    dagflow::DagStatus rerun = pipeline.execute(dagflow::ScheduleMode::Wave);
    EXPECT_TRUE(rerun.isOK());
    EXPECT_FALSE(pipeline.isCancelled());
    EXPECT_EQ(2, ca.load());
    EXPECT_EQ(1, cb.load());
}

TEST(DagFlowControlTest, YieldResumePausesDispatch) {
    std::atomic<int> ca{0}, cb{0};
    std::atomic<bool> yielded{false};
    int observedWhilePaused = -1;
    dagflow::DagPipeline pipeline(dagflowTestConfig());
    dagflow::DagPipeline* pPipeline = &pipeline;

    auto* a = pipeline.addTask<YieldTask>({}, "yield_task", pPipeline, &ca, &yielded);
    pipeline.addTask<WorkTask>({a}, "after_yield", nullptr, &cb);
    std::atomic<int>* pCb = &cb;

    std::thread resumer([pPipeline, &yielded, pCb, &observedWhilePaused]() {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(1000);
        while (!yielded.load(std::memory_order_acquire) &&
               std::chrono::steady_clock::now() < deadline) {
            std::this_thread::yield();
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(30));
        observedWhilePaused = pCb->load(std::memory_order_relaxed);
        pPipeline->resume();
    });

    dagflow::DagStatus status = pipeline.execute(dagflow::ScheduleMode::Wave);
    resumer.join();

    EXPECT_TRUE(status.isOK());
    EXPECT_EQ(0, observedWhilePaused);
    EXPECT_EQ(1, ca.load());
    EXPECT_EQ(1, cb.load());
}

TEST(DagFlowControlTest, CooperativeHoldUntilCancel) {
    std::atomic<int> ca{0}, cb{0};
    std::atomic<bool> started{false};
    bool sawCancel = false;
    dagflow::DagPipeline pipeline(dagflowTestConfig());

    auto* a = pipeline.addTask<CooperativeHoldTask>({}, "holder", &ca, &started, &sawCancel);
    pipeline.addTask<WorkTask>({a}, "after_hold", nullptr, &cb);

    std::thread canceller([&pipeline, &started]() {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(1000);
        while (!started.load(std::memory_order_acquire) &&
               std::chrono::steady_clock::now() < deadline) {
            std::this_thread::yield();
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(30));
        pipeline.cancel();
    });

    dagflow::DagStatus status = pipeline.execute(dagflow::ScheduleMode::Wave);
    canceller.join();

    EXPECT_EQ(-2, status.code());
    EXPECT_TRUE(sawCancel);
    EXPECT_EQ(1, ca.load());
    EXPECT_EQ(0, cb.load());
}

// ---------------------------------------------------------------------------
// DagFlowDumpTest
// ---------------------------------------------------------------------------

TEST(DagFlowDumpTest, ProducesGraphvizDot) {
    dagflow::DagPipeline pipeline(dagflowTestConfig());
    auto* a = pipeline.addTask<WorkTask>({}, "a-b", nullptr, nullptr);
    pipeline.addTask<WorkTask>({a}, "choose me", nullptr, nullptr);

    std::stringstream ss;
    pipeline.dump(ss);
    const std::string dot = ss.str();

    EXPECT_TRUE(contains(dot, "digraph DagFlow"));
    EXPECT_TRUE(contains(dot, "n0_a_b"));
    EXPECT_TRUE(contains(dot, "n1_choose_me"));
    EXPECT_TRUE(contains(dot, " -> "));
}

TEST(DagFlowDumpTest, TimingRecorderFeedsPerfLabels) {
    dagflow::TimingRecorder recorder;
    dagflow::DagPipeline pipeline(dagflowTestConfig());
    pipeline.addInterceptor(recorder.interceptor());
    pipeline.addTask<WorkTask>({}, "perf_node", nullptr, nullptr, 5);

    dagflow::DagStatus status = pipeline.execute(dagflow::ScheduleMode::Wave);
    const dagflow::PerfMap perf = recorder.snapshot();

    EXPECT_TRUE(status.isOK());
    ASSERT_EQ(1u, perf.size());
    ASSERT_EQ(1u, perf.count("perf_node"));
    EXPECT_EQ(1u, perf.at("perf_node").count);
    EXPECT_GT(perf.at("perf_node").totalUs, 0);

    std::stringstream ss;
    dagflow::DagDump::toDot(pipeline.tasks(), ss, &perf);
    const std::string dot = ss.str();
    EXPECT_TRUE(contains(dot, "perf_node"));
    EXPECT_TRUE(contains(dot, "avg "));
    EXPECT_TRUE(contains(dot, "us x 1"));
}

// ---------------------------------------------------------------------------
// DagFlowApiTest
// ---------------------------------------------------------------------------

TEST(DagFlowApiTest, StreamOperatorAddsDependency) {
    Probe probe;
    dagflow::DagPipeline pipeline(dagflowTestConfig());

    auto* a = pipeline.addTask<WorkTask>({}, "a", &probe, nullptr);
    auto* b = pipeline.addTask<WorkTask>({}, "b", &probe, nullptr);
    auto* x = pipeline.addTask<WorkTask>({}, "x", &probe, nullptr);
    auto* y = pipeline.addTask<WorkTask>({}, "y", &probe, nullptr);

    dagflow::depend(*a, *b);
    (*x) >> (*y);

    ASSERT_EQ(1u, b->predecessors().size());
    EXPECT_EQ(a, b->predecessors()[0]);
    ASSERT_EQ(1u, y->predecessors().size());
    EXPECT_EQ(x, y->predecessors()[0]);

    EXPECT_TRUE(pipeline.execute(dagflow::ScheduleMode::Wave).isOK());
    EXPECT_LT(probe.indexOf("a"), probe.indexOf("b"));
    EXPECT_LT(probe.indexOf("x"), probe.indexOf("y"));
}

TEST(DagFlowApiTest, OperatorArrowSyntax) {
    Probe probe;
    dagflow::DagPipeline pipeline(dagflowTestConfig());

    auto* a = pipeline.addTask<WorkTask>({}, "arrow_a", &probe, nullptr);
    auto* b = pipeline.addTask<WorkTask>({}, "arrow_b", &probe, nullptr);
    auto* c = pipeline.addTask<WorkTask>({}, "arrow_c", &probe, nullptr);
    ((*a) >> (*b)) >> (*c);

    ASSERT_EQ(1u, b->predecessors().size());
    EXPECT_EQ(a, b->predecessors()[0]);
    ASSERT_EQ(1u, c->predecessors().size());
    EXPECT_EQ(b, c->predecessors()[0]);

    EXPECT_TRUE(pipeline.execute(dagflow::ScheduleMode::Wave).isOK());
    EXPECT_EQ(0, probe.indexOf("arrow_a"));
    EXPECT_LT(probe.indexOf("arrow_a"), probe.indexOf("arrow_b"));
    EXPECT_LT(probe.indexOf("arrow_b"), probe.indexOf("arrow_c"));
}

TEST(DagFlowApiTest, TaskGroupChildTasksAndCount) {
    dagflow::DagPipeline pipeline(dagflowTestConfig());
    auto* group = pipeline.addTask<dagflow::TaskGroup>({}, "group");
    auto* first = group->addChild<WorkTask>({}, "child1", nullptr, nullptr);
    auto* second = group->addChild<WorkTask>({first}, "child2", nullptr, nullptr);

    const std::vector<dagflow::DagTask*> children = group->childTasks();

    EXPECT_EQ(2u, group->childCount());
    ASSERT_EQ(2u, children.size());
    EXPECT_EQ(first, children[0]);
    EXPECT_EQ(second, children[1]);
    ASSERT_EQ(1u, second->predecessors().size());
    EXPECT_EQ(first, second->predecessors()[0]);
}

TEST(DagFlowApiTest, SomeThresholdRuntimeSetter) {
    Probe probe;
    std::atomic<int> c0{0}, c1{0}, c2{0}, c3{0};
    dagflow::DagPipeline pipeline(dagflowTestConfig());

    auto* some = pipeline.addTask<dagflow::SomeTask>({}, "some");
    some->setThreshold(4);
    some->setThreshold(2);
    EXPECT_EQ(2u, some->threshold());
    some->addChild<WorkTask>({}, "q1", &probe, &c0, 40);
    some->addChild<WorkTask>({}, "q2", &probe, &c1, 80);
    some->addChild<WorkTask>({}, "q3", &probe, &c2, 800);
    some->addChild<WorkTask>({}, "q4", &probe, &c3, 850);

    const auto begin = std::chrono::steady_clock::now();
    dagflow::DagStatus status = pipeline.execute(dagflow::ScheduleMode::Wave);
    const int64_t cost = elapsedMs(begin);

    EXPECT_TRUE(status.isOK());
    EXPECT_LT(cost, 500);
    EXPECT_TRUE(waitUntil([&c0, &c1, &c2, &c3]() {
        return c0.load() == 1 && c1.load() == 1 && c2.load() == 1 && c3.load() == 1;
    }, 2500));
}

TEST(DagFlowApiTest, PredicateSequentialMode) {
    Probe probe;
    std::atomic<int> c0{0}, c1{0}, c2{0};
    bool yes = true;
    bool no = false;
    bool* pYes = &yes;
    bool* pNo = &no;
    dagflow::DagPipeline pipeline(dagflowTestConfig());

    auto* predicate = pipeline.addTask<dagflow::PredicateTask>({}, "predicate");
    predicate->setSequential(true);
    EXPECT_TRUE(predicate->sequential());
    predicate->addMatched<WorkTask>([pYes](const dagflow::RunContext&) { return *pYes; },
                                    {}, "seq1", &probe, &c0);
    predicate->addMatched<WorkTask>([pNo](const dagflow::RunContext&) { return *pNo; },
                                    {}, "seq2", &probe, &c1);
    predicate->addMatched<WorkTask>([pYes](const dagflow::RunContext&) { return *pYes; },
                                    {}, "seq3", &probe, &c2);

    dagflow::DagStatus status = pipeline.execute(dagflow::ScheduleMode::Wave);

    EXPECT_TRUE(status.isOK());
    EXPECT_EQ(1, c0.load());
    EXPECT_EQ(0, c1.load());
    EXPECT_EQ(1, c2.load());
    ASSERT_EQ(2u, probe.size());
    EXPECT_TRUE(probe.at(0, "seq1"));
    EXPECT_TRUE(probe.at(1, "seq3"));
    EXPECT_GE(pipeline.lastReport().skipped, 1u);
}

TEST(DagFlowApiTest, AnalyzerComputesDepthAndWidth) {
    dagflow::DagPipeline pipeline(dagflowTestConfig());

    auto* a = pipeline.addTask<WorkTask>({}, "depth_a", nullptr, nullptr);
    auto* b = pipeline.addTask<WorkTask>({a}, "depth_b", nullptr, nullptr);
    auto* c = pipeline.addTask<WorkTask>({b}, "depth_c", nullptr, nullptr);
    pipeline.addTask<WorkTask>({a}, "depth_d", nullptr, nullptr);

    std::size_t maxParallelism = 0;
    std::size_t depth = 0;
    dagflow::DagAnalyzer::analyze(pipeline.tasks(), maxParallelism, depth);

    EXPECT_EQ(3u, depth);
    EXPECT_EQ(2u, maxParallelism);

    EXPECT_TRUE(pipeline.execute(dagflow::ScheduleMode::Wave).isOK());
    EXPECT_EQ(2u, pipeline.lastReport().maxParallelism);
}

TEST(DagFlowApiTest, PoolAccessorAndClearLifecycle) {
    bool directRan = false;
    bool* pDirectRan = &directRan;
    dagflow::DagPipeline pipeline(dagflowTestConfig());

    std::future<int> direct = pipeline.pool().SubmitJob([pDirectRan]() {
        *pDirectRan = true;
        return 7;
    });
    EXPECT_EQ(7, direct.get());
    EXPECT_TRUE(directRan);

    std::atomic<int> beforeCount{0};
    pipeline.addTask<WorkTask>({}, "before_clear", nullptr, &beforeCount);
    ASSERT_EQ(1u, pipeline.tasks().size());
    EXPECT_TRUE(pipeline.execute(dagflow::ScheduleMode::Wave).isOK());
    EXPECT_EQ(1, beforeCount.load());

    pipeline.clear();
    EXPECT_TRUE(pipeline.tasks().empty());

    bool afterClearRan = false;
    bool* pAfterClearRan = &afterClearRan;
    std::future<void> reuse = pipeline.pool().SubmitJob([pAfterClearRan]() {
        *pAfterClearRan = true;
    });
    reuse.get();
    EXPECT_TRUE(afterClearRan);

    std::atomic<int> afterCount{0};
    pipeline.addTask<WorkTask>({}, "after_clear", nullptr, &afterCount);
    EXPECT_TRUE(pipeline.execute(dagflow::ScheduleMode::Wave).isOK());
    EXPECT_EQ(1, afterCount.load());
}
