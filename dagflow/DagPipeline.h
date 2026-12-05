#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <iosfwd>
#include <memory>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include "dagflow/DagReport.h"
#include "dagflow/DagStatus.h"
#include "dagflow/DagTask.h"
#include "dagflow/IPeriodicJob.h"
#include "dagflow/ParamStore.h"
#include "dagflow/PeriodicJob.h"
#include "dagflow/ScheduleMode.h"
#include "dagflow/TaskInterceptor.h"
#include "dagflow/detail/RunControl.h"
#include "dagflow/detail/RunCounters.h"
#include "threadpool/ThreadPool.h"

namespace dagflow {

// 构图 + 执行 + 监控的唯一门面。
class DagPipeline {
public:
    explicit DagPipeline(ThreadPoolConfig cfg = {});
    ~DagPipeline();

    DagPipeline(const DagPipeline&) = delete;
    DagPipeline& operator=(const DagPipeline&) = delete;

    template <class T, class... Args>
    T* addTask(std::vector<DagTask*> deps, std::string name, Args&&... args) {
        static_assert(std::is_base_of_v<DagTask, T>, "pipeline tasks must derive from DagTask");
        auto owned = std::make_unique<T>(std::forward<Args>(args)...);
        T* raw = owned.get();
        raw->setName(std::move(name));
        for (DagTask* dependency : deps) {
            if (dependency != nullptr) {
                raw->addPredecessor(dependency);
            }
        }
        m_taskViews.push_back(raw);
        m_tasks.push_back(std::move(owned));
        return raw;
    }

    template <class T, class... Args>
    T* createParam(std::string name, Args&&... args) {
        return m_params.create<T>(std::move(name), std::forward<Args>(args)...);
    }

    DagStatus execute(ScheduleMode mode = ScheduleMode::Wave);

    void cancel();
    void yield();
    void resume();
    bool isCancelled() const;

    DagReport lastReport() const;
    void setReportCallback(std::function<void(const DagStatus&)> callback);
    ThreadPoolStatistics poolStatistics() const;
    void dump(std::ostream& os) const;

    // 高级用法：直接访问底层线程池与任务/参数。
    ThreadPool& pool() { return *m_pool; }
    const ThreadPool& pool() const { return *m_pool; }
    ParamStore& params() { return m_params; }
    const std::vector<DagTask*>& tasks() const { return m_taskViews; }

    void addInterceptor(TaskInterceptor interceptor);
    void depend(DagTask* from, DagTask* to);

    // 周期任务：指针版本不接管所有权，shared_ptr/模板版本接管。
    void addPeriodicJob(PeriodicJob* job);
    void addPeriodicJob(std::shared_ptr<PeriodicJob> job);

    template <class TJob, class... Args>
    TJob* addPeriodicJob(Args&&... args) {
        static_assert(std::is_base_of_v<PeriodicJob, TJob>,
                      "periodic jobs must derive from PeriodicJob");
        auto job = std::make_shared<TJob>(std::forward<Args>(args)...);
        TJob* raw = job.get();
        m_ownedPeriodicJobs.push_back(job);
        m_periodicJobs.push_back(job.get());
        return raw;
    }

    // 只清空任务与图，保留线程池/参数以便复用。
    void clear();

private:
    DagReport buildReport(const detail::RunCounters& counters, int64_t wallUs) const;
    void publishReport(const DagStatus& status);

    ThreadPoolConfig m_config;
    std::vector<std::unique_ptr<DagTask>> m_tasks;
    std::vector<DagTask*> m_taskViews;
    ParamStore m_params;
    std::vector<TaskInterceptor> m_interceptors;
    std::vector<PeriodicJob*> m_periodicJobs;
    std::vector<std::shared_ptr<PeriodicJob>> m_ownedPeriodicJobs;
    DagReport m_lastReport;
    std::function<void(const DagStatus&)> m_reportCallback;
    std::shared_ptr<detail::RunControl> m_control;

    // 最后声明 → 最先析构并 join 全部 worker，保证后台收尾安全。
    std::unique_ptr<ThreadPool> m_pool;
};

}  // namespace dagflow
