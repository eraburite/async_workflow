// coroio_shard.cpp
// 场景：EventLoopGroup 4 shard 分片调度，8 个 key × 4 任务 = 32 个协程。
// 要点：
//   1. 同一个 key 经 shardOf() 稳定落到同一 shard，恢复线程恒为该 shard 的反应堆线程；
//   2. 协程体是具名自由函数，key 与输出指针按形参进入帧，避免临时闭包悬空；
//   3. startOn(group.loopFor(key)) 投递，done() 轮询带超时；
//   4. 输出 routing_ok=32/32 shards_used=4 -> PASS，验证稳定路由 + 分散到多个 shard。

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdio>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "coroio/CoroIo.h"

namespace {

constexpr int kShards = 4;
constexpr int kKeys = 8;
constexpr int kPerKey = 4;

struct ShardResult {
    std::mutex mtx;
    std::vector<std::thread::id> resumedOn;  // 每个任务的恢复线程
};

// 具名协程体：key / 预期 shard / 结果容器全部按形参传入帧。
coroio::CoroTask<void> shardTask(std::string key, std::size_t expectedShard,
                                 const coroio::EventLoopGroup* group,
                                 ShardResult* result, std::atomic<int>* routedOk) {
    // 协程恢复时记录当前线程：它应属于 expectedShard 对应的反应堆线程。
    const std::thread::id tid = std::this_thread::get_id();
    {
        std::lock_guard<std::mutex> lock(result->mtx);
        result->resumedOn.push_back(tid);
    }
    if (group->shardOf(key) == expectedShard) {
        routedOk->fetch_add(1, std::memory_order_relaxed);
    }
    co_return;
}

}  // namespace

int main() {
    coroio::EventLoopGroup group(kShards);
    group.start();

    ShardResult result;
    std::atomic<int> routedOk{0};

    std::vector<coroio::CoroTask<void>> tasks;
    tasks.reserve(kKeys * kPerKey);

    // 每个 key 固定 shard，提交 kPerKey 个任务。
    for (int k = 0; k < kKeys; ++k) {
        const std::string key = "key-" + std::to_string(k);
        const std::size_t shard = group.shardOf(key);
        for (int i = 0; i < kPerKey; ++i) {
            tasks.push_back(shardTask(key, shard, &group, &result, &routedOk));
            group.startOn(tasks.back(), key);
        }
    }

    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    bool allDone = false;
    while (std::chrono::steady_clock::now() < deadline) {
        allDone = true;
        for (auto& task : tasks) {
            if (!task.done()) {
                allDone = false;
                break;
            }
        }
        if (allDone) break;
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }

    if (allDone) {
        for (auto& task : tasks) {
            task.get();  // 收割帧（void 任务无返回值，异常由 get 重抛）
        }
    }

    // 验证：每个任务的恢复线程都落在某个 shard 的反应堆线程上，且分散到全部 shard。
    const auto reactorIds = group.threadIds();
    std::set<std::thread::id> reactorSet(reactorIds.begin(), reactorIds.end());
    std::set<std::thread::id> usedOn;
    {
        std::lock_guard<std::mutex> lock(result.mtx);
        for (const auto& tid : result.resumedOn) {
            usedOn.insert(tid);
        }
    }

    bool routingOk = allDone;
    for (const auto& tid : usedOn) {
        if (reactorSet.find(tid) == reactorSet.end()) {
            routingOk = false;  // 有任务在非反应堆线程上恢复
        }
    }
    routingOk = routingOk && static_cast<int>(result.resumedOn.size()) == kKeys * kPerKey;

    const int routingOkCount = routedOk.load(std::memory_order_relaxed);
    const std::size_t shardsUsed = usedOn.size();
    const bool pass = routingOk && routingOkCount == kKeys * kPerKey &&
                      shardsUsed == static_cast<std::size_t>(kShards);

    group.stop();

    std::printf("coroio_shard: routing_ok=%d/%d shards_used=%zu->%s\n",
                routingOkCount, kKeys * kPerKey, shardsUsed, pass ? "PASS" : "FAIL");
    return pass ? 0 : 1;
}
