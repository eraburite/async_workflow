#include "dagflow/detail/DagScheduler.h"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <exception>
#include <future>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "dagflow/DagTask.h"
#include "dagflow/RunContext.h"
#include "dagflow/TaskInterceptor.h"
#include "threadpool/ThreadPool.h"

namespace dagflow {
namespace detail {
namespace {

// 调度期临时节点：任务对象本身不携带任何这些状态。
struct RunNode {
    DagTask* task = nullptr;
    std::vector<std::size_t> successors;
    std::atomic<std::size_t> pendingDeps{0};
    int timeoutMs = 0;
    TimeoutStrategy timeoutStrategy = TimeoutStrategy::AsError;
    bool finished = false;
    bool dispatched = false;
};

// HoldByPipeline 的超时 future 收集器；schedule 末尾统一 drain。
class PendingHolder {
public:
    void attach(std::future<DagStatus> future) {
        std::lock_guard<std::mutex> lock(m_mutex);
        m_futures.push_back(std::move(future));
    }

    DagStatus drain(DagStatus status) {
        std::vector<std::future<DagStatus>> pending;
        {
            std::lock_guard<std::mutex> lock(m_mutex);
            pending.swap(m_futures);
        }
        for (auto& future : pending) {
            if (!future.valid()) {
                continue;
            }
            try {
                (void)future.get();  // 异常在 executeTask 内已隔离，这里再兜一层
            } catch (...) {
            }
        }
        return status;
    }

private:
    std::mutex m_mutex;
    std::vector<std::future<DagStatus>> m_futures;
};

// 统一单任务执行核心：beforeRun → timed(run) → afterRun，双层异常隔离。
// 只吃指针 + ctx 值拷贝，可脱离调度栈。
DagStatus executeTask(DagTask* task, RunContext& ctx) {
    // 任务体内派生的子图/异步工作不能重用池线程（真实池默认仅 1 线程）。
    RunContext local = ctx.withNested();
    const std::vector<TaskInterceptor>* interceptors = ctx.interceptors();
    if (interceptors != nullptr) {
        for (const TaskInterceptor& interceptor : *interceptors) {
            if (interceptor.beforeRun) {
                interceptor.beforeRun(*task);
            }
        }
    }

    DagStatus status;
    try {
        status = local.timed([&]() { return task->run(local); });
    } catch (const std::exception& e) {
        status = DagStatus::fail(e.what());
    } catch (...) {
        status = DagStatus::fail("unknown exception from task");
    }

    if (interceptors != nullptr) {
        for (const TaskInterceptor& interceptor : *interceptors) {
            if (interceptor.afterRun) {
                interceptor.afterRun(*task, status);
            }
        }
    }
    return status;
}

// 把真正的工作直接作为池作业提交；池线程内不再等待别的池作业（避免自饥饿）。
std::future<DagStatus> submitTask(DagTask* task, RunContext& ctx) {
    RunContext local = ctx;
    auto body = [task, local]() mutable { return executeTask(task, local); };
    if (ctx.isNested()) {
        return RunContext::submitDetached(std::move(body));
    }
    return ctx.pool().SubmitJob(task->name(), 0, std::chrono::milliseconds{0}, std::move(body));
}

DagStatus takeResult(std::future<DagStatus>& future) {
    try {
        return future.get();
    } catch (const std::exception& e) {
        return DagStatus::fail(e.what());
    } catch (...) {
        return DagStatus::fail("unknown exception from task");
    }
}

// 超时分流：由调度线程（或专门的等待线程）wait_for，不占用池线程。
DagStatus applyTimeout(RunNode& node, std::future<DagStatus>& future,
                       const std::shared_ptr<PendingHolder>& holder) {
    if (node.timeoutMs <= 0) {
        node.finished = true;
        return takeResult(future);
    }
    if (future.wait_for(std::chrono::milliseconds(node.timeoutMs)) == std::future_status::ready) {
        node.finished = true;
        return takeResult(future);
    }

    // 超时：节点已派发，不计 skipped；finished 置位防止取消时重复计数。
    node.finished = true;
    switch (node.timeoutStrategy) {
        case TimeoutStrategy::HoldByPipeline:
            holder->attach(std::move(future));
            return DagStatus::success();
        case TimeoutStrategy::NoHold:
            return DagStatus::success();
        case TimeoutStrategy::AsError:
        default:
            return DagStatus::fail("timed out");
    }
}

void skipUndispatched(std::vector<RunNode>& nodes, RunContext& ctx) {
    for (RunNode& node : nodes) {
        if (!node.finished && !node.dispatched) {
            node.finished = true;
            ctx.counters()->skip();
        }
    }
}

DagStatus scheduleWave(std::vector<RunNode>& nodes, RunContext& ctx,
                       const std::shared_ptr<PendingHolder>& holder) {
    std::vector<std::size_t> ready;
    for (std::size_t i = 0; i < nodes.size(); ++i) {
        if (nodes[i].pendingDeps.load() == 0) {
            ready.push_back(i);
        }
    }

    std::size_t executed = 0;
    while (executed < nodes.size()) {
        if (ready.empty()) {
            return DagStatus::fail("cycle detected");
        }

        ctx.control()->checkpoint();
        if (ctx.cancelled()) {
            skipUndispatched(nodes, ctx);
            return holder->drain(DagStatus::fail("dag cancelled", -2));
        }

        // 整轮先全部提交，再在调度线程收齐；池作业内部绝不阻塞等待同伴。
        std::vector<std::future<DagStatus>> futures;
        std::vector<std::size_t> attempted;
        std::string submitError;
        for (std::size_t index : ready) {
            if (ctx.cancelled()) {
                break;  // Wave：取消后不再提交当轮剩余节点
            }
            try {
                futures.push_back(submitTask(nodes[index].task, ctx));
                nodes[index].dispatched = true;
                attempted.push_back(index);
            } catch (const std::exception& e) {
                submitError = e.what();
                break;
            } catch (...) {
                submitError = "task submission failed";
                break;
            }
        }

        // 提交循环中途取消：不再提交当轮剩余，立即按取消收敛（code=-2）。
        // 若在此处仅 break，下一轮可能因 ready 为空被误判为环（返回 -1）。
        if (submitError.empty() && ctx.cancelled()) {
            skipUndispatched(nodes, ctx);
            return holder->drain(DagStatus::fail("dag cancelled", -2));
        }

        DagStatus waveStatus =
            submitError.empty() ? DagStatus::success() : DagStatus::fail(submitError);
        for (std::size_t i = 0; i < futures.size(); ++i) {
            DagStatus status = applyTimeout(nodes[attempted[i]], futures[i], holder);
            if (!status.isOK() && waveStatus.isOK()) {
                waveStatus = status;  // 首个失败胜出
            }
        }
        executed += attempted.size();

        if (!waveStatus.isOK()) {
            skipUndispatched(nodes, ctx);
            return holder->drain(waveStatus);
        }

        std::vector<std::size_t> next;
        for (std::size_t index : attempted) {
            for (std::size_t successor : nodes[index].successors) {
                if (nodes[successor].pendingDeps.fetch_sub(1) == 1) {
                    next.push_back(successor);
                }
            }
        }
        ready.swap(next);
    }
    return holder->drain(DagStatus::success());
}

// Dynamic 共享状态：节点表/ctx/holder 全部堆化，取消提前返回时在途回调依旧安全。
struct DynamicShared {
    std::vector<RunNode> nodes;
    RunContext ctx;
    std::shared_ptr<PendingHolder> holder;
    std::mutex mutex;
    std::condition_variable cv;
    std::size_t inflight = 0;
    bool aborted = false;
    DagStatus finalStatus = DagStatus::success();
};

void launchOne(const std::shared_ptr<DynamicShared>& shared, std::size_t index);

// 调用方持锁：预留一个 inflight 槽位，返回 false 表示取消/中止而跳过该节点。
bool reserveOne(const std::shared_ptr<DynamicShared>& shared, std::size_t index) {
    if (shared->aborted || shared->ctx.cancelled()) {
        if (!shared->nodes[index].finished) {
            shared->nodes[index].finished = true;
            shared->ctx.counters()->skip();
        }
        // 取消可能在"已 reserve、尚未 SubmitJob"的窗口发生；该窗口没有其它
        // 完成回调来收敛状态，必须在此置位，否则 drain 会拿到初始 success(0)。
        if (shared->finalStatus.isOK()) {
            shared->finalStatus = DagStatus::fail("dag cancelled", -2);
        }
        shared->aborted = true;
        return false;
    }
    ++shared->inflight;  // 先预留，避免 inflight 在派发间隙瞬时归零
    shared->nodes[index].dispatched = true;
    return true;
}

// 完成收敛：锁内 inflight--/失败与取消判定/收集并预留就绪后继，锁外派发。
void finishOne(const std::shared_ptr<DynamicShared>& shared, std::size_t index,
               const DagStatus& status) {
    std::vector<std::size_t> readyNext;
    {
        std::lock_guard<std::mutex> lock(shared->mutex);
        if (shared->nodes[index].finished) {
            return;  // 超时已先行收敛，后台真正结束时不再重复计数
        }
        shared->nodes[index].finished = true;
        if (shared->inflight > 0) {
            --shared->inflight;
        }
        if (!status.isOK() && shared->finalStatus.isOK()) {
            shared->finalStatus = status;
            shared->aborted = true;
        }
        if (shared->ctx.cancelled() && shared->finalStatus.isOK()) {
            shared->finalStatus = DagStatus::fail("dag cancelled", -2);
            shared->aborted = true;
        }
        if (shared->aborted) {
            for (RunNode& candidate : shared->nodes) {
                if (!candidate.finished && !candidate.dispatched) {
                    candidate.finished = true;
                    shared->ctx.counters()->skip();
                }
            }
        } else {
            for (std::size_t successor : shared->nodes[index].successors) {
                if (shared->nodes[successor].pendingDeps.fetch_sub(1) == 1 &&
                    reserveOne(shared, successor)) {
                    readyNext.push_back(successor);
                }
            }
        }
    }

    for (std::size_t next : readyNext) {
        launchOne(shared, next);
    }
    shared->cv.notify_all();
}

void launchOne(const std::shared_ptr<DynamicShared>& shared, std::size_t index) {
    shared->ctx.control()->checkpoint();  // 只拦 yield，不拦 cancel

    if (shared->ctx.cancelled()) {
        {
            std::lock_guard<std::mutex> lock(shared->mutex);
            if (!shared->nodes[index].finished) {
                shared->nodes[index].finished = true;
                shared->ctx.counters()->skip();
            }
            if (shared->inflight > 0) {
                --shared->inflight;
            }
            // checkpoint 只拦 yield；取消在此处放行后必须自行收敛为 -2，
            // 否则当这是最后一个在途节点时 drain 会返回 0。
            if (shared->finalStatus.isOK()) {
                shared->finalStatus = DagStatus::fail("dag cancelled", -2);
            }
            shared->aborted = true;
        }
        shared->cv.notify_all();
        return;
    }

    RunNode& node = shared->nodes[index];
    DagTask* task = node.task;
    auto promise = std::make_shared<std::promise<DagStatus>>();
    std::future<DagStatus> future = promise->get_future();
    RunContext taskCtx = shared->ctx;

    try {
        shared->ctx.pool().SubmitJob(
            task->name(), 0, std::chrono::milliseconds{0},
            [task, taskCtx, shared, index, promise]() mutable {
                DagStatus status = executeTask(task, taskCtx);
                try {
                    promise->set_value(status);
                } catch (...) {
                }
                finishOne(shared, index, status);
            });
    } catch (...) {
        std::lock_guard<std::mutex> lock(shared->mutex);
        if (shared->inflight > 0) {
            --shared->inflight;
        }
        node.finished = true;
        if (shared->finalStatus.isOK()) {
            shared->finalStatus = DagStatus::fail("task submission failed");
        }
        shared->aborted = true;
        shared->cv.notify_all();
        return;
    }

    if (node.timeoutMs > 0) {
        // 专门等待线程做 wait_for，不占池槽位；捕获 shared_ptr 保证生命周期安全。
        const int timeoutMs = node.timeoutMs;
        const TimeoutStrategy strategy = node.timeoutStrategy;
        std::thread([shared, index, future = std::move(future), timeoutMs, strategy]() mutable {
            if (future.wait_for(std::chrono::milliseconds(timeoutMs)) ==
                std::future_status::timeout) {
                if (strategy == TimeoutStrategy::HoldByPipeline) {
                    shared->holder->attach(std::move(future));
                }
                DagStatus status = strategy == TimeoutStrategy::AsError
                                       ? DagStatus::fail("timed out")
                                       : DagStatus::success();
                finishOne(shared, index, status);
            }
        }).detach();
    }
}

DagStatus scheduleDynamic(std::vector<RunNode>& nodes, RunContext& ctx,
                          const std::shared_ptr<PendingHolder>& holder) {
    auto shared = std::make_shared<DynamicShared>();
    shared->nodes = std::move(nodes);
    shared->ctx = ctx;
    shared->holder = holder;

    std::vector<std::size_t> entries;
    for (std::size_t i = 0; i < shared->nodes.size(); ++i) {
        if (shared->nodes[i].pendingDeps.load() == 0) {
            entries.push_back(i);
        }
    }
    if (entries.empty()) {
        return DagStatus::fail("cycle detected");
    }

    std::vector<std::size_t> toLaunch;
    {
        std::lock_guard<std::mutex> lock(shared->mutex);
        for (std::size_t index : entries) {
            if (reserveOne(shared, index)) {
                toLaunch.push_back(index);
            }
        }
    }
    for (std::size_t index : toLaunch) {
        launchOne(shared, index);
    }

    {
        std::unique_lock<std::mutex> lock(shared->mutex);
        shared->cv.wait(lock, [&shared]() { return shared->inflight == 0 || shared->aborted; });
    }
    return shared->holder->drain(shared->finalStatus);
}

}  // namespace

DagStatus DagScheduler::schedule(const std::vector<DagTask*>& tasks, RunContext& ctx,
                                 ScheduleMode mode) {
    if (tasks.empty()) {
        return DagStatus::success();
    }

    std::vector<RunNode> nodes(tasks.size());
    std::unordered_map<DagTask*, std::size_t> index;
    for (std::size_t i = 0; i < tasks.size(); ++i) {
        nodes[i].task = tasks[i];
        nodes[i].timeoutMs = tasks[i]->timeoutMs();
        nodes[i].timeoutStrategy = tasks[i]->timeoutStrategy();
        index.emplace(tasks[i], i);
    }

    for (std::size_t i = 0; i < tasks.size(); ++i) {
        for (DagTask* predecessor : tasks[i]->predecessors()) {
            if (predecessor == nullptr) {
                continue;
            }
            auto found = index.find(predecessor);
            if (found == index.end()) {
                return DagStatus::fail("unregistered dependency for task: " + tasks[i]->name());
            }
            if (found->second == i) {
                return DagStatus::fail("cycle detected: self dependency in " + tasks[i]->name());
            }
            nodes[i].pendingDeps.fetch_add(1);
            nodes[found->second].successors.push_back(i);
        }
    }

    auto holder = std::make_shared<PendingHolder>();
    if (mode == ScheduleMode::Dynamic) {
        return scheduleDynamic(nodes, ctx, holder);
    }
    return scheduleWave(nodes, ctx, holder);
}

DagStatus DagScheduler::scheduleNode(DagTask* task, RunContext& ctx) {
    if (task == nullptr) {
        return DagStatus::success();
    }
    RunNode node;
    node.task = task;
    node.timeoutMs = task->timeoutMs();
    node.timeoutStrategy = task->timeoutStrategy();
    auto holder = std::make_shared<PendingHolder>();

    std::future<DagStatus> future = submitTask(task, ctx);
    return applyTimeout(node, future, holder);
}

}  // namespace detail
}  // namespace dagflow
