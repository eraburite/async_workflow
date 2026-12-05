#include "dagflow/DagPipeline.h"

#include <chrono>
#include <string>

#include "base/Log.h"
#include "dagflow/RunContext.h"
#include "dagflow/detail/DagScheduler.h"
#include "dagflow/monitor/DagAnalyzer.h"
#include "dagflow/monitor/DagDump.h"

namespace dagflow {

DagPipeline::DagPipeline(ThreadPoolConfig cfg)
    : m_config(std::move(cfg)),
      m_control(std::make_shared<detail::RunControl>()),
      m_pool(std::make_unique<ThreadPool>(m_config)) {}

DagPipeline::~DagPipeline() = default;

DagStatus DagPipeline::execute(ScheduleMode mode) {
    const auto wallStart = std::chrono::steady_clock::now();
    auto counters = std::make_shared<detail::RunCounters>();
    m_control->reset();

    for (PeriodicJob* job : m_periodicJobs) {
        if (job != nullptr) {
            job->start();
        }
    }
    for (const auto& task : m_tasks) {
        if (task != nullptr) {
            task->setup();
        }
    }

    RunContext ctx(*m_pool, m_params, counters, m_control,
                   m_interceptors.empty() ? nullptr : &m_interceptors);
    DagStatus status = detail::DagScheduler::schedule(m_taskViews, ctx, mode);

    for (auto it = m_tasks.rbegin(); it != m_tasks.rend(); ++it) {
        if (*it != nullptr) {
            (*it)->teardown();
        }
    }
    for (PeriodicJob* job : m_periodicJobs) {
        if (job != nullptr) {
            job->stop();
        }
    }

    const int64_t wallUs = std::chrono::duration_cast<std::chrono::microseconds>(
                               std::chrono::steady_clock::now() - wallStart)
                               .count();
    m_lastReport = buildReport(*counters, wallUs);
    publishReport(status);
    return status;
}

void DagPipeline::cancel() { m_control->cancel(); }
void DagPipeline::yield() { m_control->yield(); }
void DagPipeline::resume() { m_control->resume(); }
bool DagPipeline::isCancelled() const { return m_control->cancelled(); }

DagReport DagPipeline::lastReport() const { return m_lastReport; }

void DagPipeline::setReportCallback(std::function<void(const DagStatus&)> callback) {
    m_reportCallback = std::move(callback);
}

ThreadPoolStatistics DagPipeline::poolStatistics() const { return m_pool->GetStatistics(); }

void DagPipeline::dump(std::ostream& os) const { DagDump::toDot(m_taskViews, os, nullptr); }

void DagPipeline::addInterceptor(TaskInterceptor interceptor) {
    m_interceptors.push_back(std::move(interceptor));
}

void DagPipeline::depend(DagTask* from, DagTask* to) {
    if (from != nullptr && to != nullptr) {
        to->addPredecessor(from);
    }
}

void DagPipeline::addPeriodicJob(PeriodicJob* job) {
    if (job != nullptr) {
        m_periodicJobs.push_back(job);
    }
}

void DagPipeline::addPeriodicJob(std::shared_ptr<PeriodicJob> job) {
    if (job != nullptr) {
        m_ownedPeriodicJobs.push_back(std::move(job));
        m_periodicJobs.push_back(m_ownedPeriodicJobs.back().get());
    }
}

void DagPipeline::clear() {
    m_tasks.clear();
    m_taskViews.clear();
}

DagReport DagPipeline::buildReport(const detail::RunCounters& counters, int64_t wallUs) const {
    DagReport report;
    report.started = counters.started();
    report.completed = counters.completed();
    report.failed = counters.failed();
    report.skipped = counters.skipped();
    report.totalRunUs = counters.totalRunUs();
    report.maxRunUs = counters.maxRunUs();
    report.wallUs = wallUs;

    std::size_t depth = 0;
    DagAnalyzer::analyze(m_taskViews, report.maxParallelism, depth);
    return report;
}

void DagPipeline::publishReport(const DagStatus& status) {
    const DagReport& report = m_lastReport;
    std::string summary = "DagFlow execute: code=" + std::to_string(status.code()) +
                          " started=" + std::to_string(report.started) +
                          " completed=" + std::to_string(report.completed) +
                          " failed=" + std::to_string(report.failed) +
                          " skipped=" + std::to_string(report.skipped) +
                          " wallUs=" + std::to_string(report.wallUs) +
                          " maxParallelism=" + std::to_string(report.maxParallelism);
    LOGI("DagFlow", "%s", summary.c_str());
    if (!status.isOK()) {
        LOGE("DagFlow", "%s",
             (std::string("DagFlow execute failed: ") + status.message()).c_str());
    }
    if (m_reportCallback) {
        m_reportCallback(status);
    }
}

}  // namespace dagflow
