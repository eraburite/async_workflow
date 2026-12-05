// DagFlow: submitAsync, BarrierTask, PeriodicJob and message topics.

#include <atomic>
#include <chrono>
#include <functional>
#include <future>
#include <iostream>
#include <memory>
#include <thread>
#include <utility>

#include "dagflow/DagFlow.h"

namespace {

struct FnTask : dagflow::DagTask {
    using Fn = std::function<dagflow::DagStatus(dagflow::RunContext&)>;
    explicit FnTask(Fn fn) : m_fn(std::move(fn)) {}
    dagflow::DagStatus run(dagflow::RunContext& ctx) override { return m_fn(ctx); }
    Fn m_fn;
};

struct TickJob : dagflow::PeriodicJob {
    explicit TickJob(std::shared_ptr<std::atomic<int>> counter) : m_counter(std::move(counter)) {}
    void tick() override { m_counter->fetch_add(1, std::memory_order_relaxed); }
    std::shared_ptr<std::atomic<int>> m_counter;
};

}  // namespace

int main() {
    ThreadPoolConfig cfg;
    cfg.MinThreadCount(3).MaxThreadCount(3).EnableMonitor(false);
    dagflow::DagPipeline pipeline(cfg);

    auto asyncSum = std::make_shared<std::atomic<int>>(0);
    auto participants = std::make_shared<std::atomic<int>>(0);
    auto received = std::make_shared<std::atomic<int>>(0);
    auto ticks = std::make_shared<std::atomic<int>>(0);
    auto verified = std::make_shared<bool>(false);

    auto* asyncTask = pipeline.addTask<FnTask>({}, "async", FnTask::Fn([asyncSum](dagflow::RunContext& ctx) {
        // Inside a task the context is nested, so this future runs on a detached thread.
        std::future<int> future = ctx.submitAsync([] {
            int sum = 0;
            for (int i = 1; i <= 100; ++i) {
                sum += i;
            }
            return sum;
        });
        asyncSum->store(future.get(), std::memory_order_relaxed);
        return dagflow::DagStatus::success();
    }));
    (void)asyncTask;

    auto topic = dagflow::topicQueue<int>("dagflow_example_async_topic_20261205");
    auto* producer = pipeline.addTask<FnTask>({}, "producer", FnTask::Fn([topic](dagflow::RunContext&) {
        for (int i = 0; i < 5; ++i) {
            topic->push(i * 10);
        }
        return dagflow::DagStatus::success();
    }));
    auto* consumer = pipeline.addTask<FnTask>({producer}, "consumer",
                                              FnTask::Fn([topic, received](dagflow::RunContext&) {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(800);
        while (received->load(std::memory_order_relaxed) < 5 &&
               std::chrono::steady_clock::now() < deadline) {
            int value = 0;
            if (topic->tryPop(value)) {
                received->fetch_add(1, std::memory_order_relaxed);
            } else {
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
        }
        return dagflow::DagStatus::success();
    }));
    (void)consumer;

    auto* barrier = pipeline.addTask<dagflow::BarrierTask>({}, "barrier");
    auto* feeder = pipeline.addTask<FnTask>({}, "feeder",
                                            FnTask::Fn([barrier, participants](dagflow::RunContext& ctx) {
        for (int i = 0; i < 3; ++i) {
            barrier->attachAsync(ctx, [participants] {
                std::this_thread::sleep_for(std::chrono::milliseconds(6));
                participants->fetch_add(1, std::memory_order_relaxed);
            });
        }
        return dagflow::DagStatus::success();
    }));
    dagflow::depend(*feeder, *barrier);
    auto* verify = pipeline.addTask<FnTask>({}, "verify", FnTask::Fn([participants, verified](
        dagflow::RunContext&) {
        *verified = (participants->load(std::memory_order_relaxed) == 3);
        return dagflow::DagStatus::success();
    }));
    dagflow::depend(*barrier, *verify);

    TickJob* job = pipeline.addPeriodicJob<TickJob>(ticks);
    job->setInterval(std::chrono::milliseconds(2));
    pipeline.addTask<FnTask>({}, "busy", FnTask::Fn([](dagflow::RunContext&) {
        std::this_thread::sleep_for(std::chrono::milliseconds(80));
        return dagflow::DagStatus::success();
    }));

    const dagflow::DagStatus status = pipeline.execute(dagflow::ScheduleMode::Wave);
    const dagflow::DagReport report = pipeline.lastReport();

    const bool ok = status.isOK() && asyncSum->load() == 5050 && received->load() == 5 &&
                    participants->load() == 3 && *verified && ticks->load() > 0 &&
                    !job->running() && report.completed == 7;

    std::cout << "asyncSum=" << asyncSum->load() << " messages=" << received->load()
              << " barrierParticipants=" << participants->load() << " ticks=" << ticks->load()
              << " completed=" << report.completed << " ok=" << (ok ? 1 : 0) << "\n";
    return ok ? 0 : 1;
}
