// DagFlow: sharded nearest-neighbour map-reduce with DistanceCalculator.

#include <cmath>
#include <functional>
#include <iostream>
#include <string>
#include <utility>
#include <vector>

#include "base/Distance.h"
#include "dagflow/DagFlow.h"

namespace {

struct FnTask : dagflow::DagTask {
    using Fn = std::function<dagflow::DagStatus(dagflow::RunContext&)>;
    explicit FnTask(Fn fn) : m_fn(std::move(fn)) {}
    dagflow::DagStatus run(dagflow::RunContext& ctx) override { return m_fn(ctx); }
    Fn m_fn;
};

struct Hit {
    int index = -1;
    double distance = 0.0;
};

struct Dataset {
    std::vector<std::vector<double>> points;
    std::vector<double> query;
};

}  // namespace

int main() {
    const int pointCount = 240;
    const int dims = 4;
    const int shards = 4;

    Dataset dataset;
    dataset.points.reserve(static_cast<std::size_t>(pointCount));
    for (int i = 0; i < pointCount; ++i) {
        std::vector<double> point;
        point.reserve(static_cast<std::size_t>(dims));
        for (int d = 0; d < dims; ++d) {
            point.push_back(std::sin(0.31 * (i + 1) * (d + 1)) * (d + 1));
        }
        dataset.points.push_back(std::move(point));
    }
    dataset.query = {0.2, -0.5, 1.0, -0.3};

    tpbase::DistanceCalculator distance(tpbase::DistanceType::Euclidean);
    int expectedIndex = -1;
    double expectedDistance = 0.0;
    for (int i = 0; i < pointCount; ++i) {
        const double d = distance.calculate(dataset.points[static_cast<std::size_t>(i)],
                                            dataset.query);
        if (expectedIndex < 0 || d < expectedDistance) {
            expectedIndex = i;
            expectedDistance = d;
        }
    }

    ThreadPoolConfig cfg;
    cfg.MinThreadCount(4).MaxThreadCount(4).EnableMonitor(false);
    dagflow::DagPipeline pipeline(cfg);
    pipeline.createParam<Dataset>("dataset", std::move(dataset));
    std::vector<dagflow::DagTask*> maps;
    maps.reserve(static_cast<std::size_t>(shards));
    for (int s = 0; s < shards; ++s) {
        pipeline.createParam<Hit>("hit" + std::to_string(s));
    }
    pipeline.createParam<Hit>("best");

    for (int s = 0; s < shards; ++s) {
        const std::string name = "hit" + std::to_string(s);
        maps.push_back(pipeline.addTask<FnTask>({}, "shard" + std::to_string(s),
                                                FnTask::Fn([name, s, shards, pointCount](
                                                    dagflow::RunContext& ctx) {
            const Dataset* data = ctx.param<Dataset>("dataset");
            tpbase::DistanceCalculator calc(tpbase::DistanceType::Euclidean);
            Hit local;
            const int first = s * pointCount / shards;
            const int last = (s + 1) * pointCount / shards;
            for (int i = first; i < last; ++i) {
                const double d = calc.calculate(data->points[static_cast<std::size_t>(i)],
                                                data->query);
                if (local.index < 0 || d < local.distance) {
                    local.index = i;
                    local.distance = d;
                }
            }
            *ctx.param<Hit>(name) = local;
            return dagflow::DagStatus::success();
        })));
    }

    pipeline.addTask<FnTask>(maps, "reduce", FnTask::Fn([shards](dagflow::RunContext& ctx) {
        Hit best;
        for (int s = 0; s < shards; ++s) {
            Hit local = *ctx.param<Hit>("hit" + std::to_string(s));
            if (best.index < 0 || local.distance < best.distance) {
                best = local;
            }
        }
        *ctx.param<Hit>("best") = best;
        return dagflow::DagStatus::success();
    }));

    const dagflow::DagStatus status = pipeline.execute(dagflow::ScheduleMode::Wave);
    const dagflow::DagReport report = pipeline.lastReport();
    const Hit best = *pipeline.params().find<Hit>("best");
    const bool ok = status.isOK() && best.index == expectedIndex &&
                    std::fabs(best.distance - expectedDistance) < 1e-9 &&
                    report.completed == static_cast<std::size_t>(shards + 1) &&
                    report.maxParallelism == static_cast<std::size_t>(shards);

    std::cout << "points=" << pointCount << " shards=" << shards << " nearest=" << best.index
              << " distance=" << best.distance << " expected=" << expectedIndex
              << " completed=" << report.completed << " ok=" << (ok ? 1 : 0) << "\n";
    return ok ? 0 : 1;
}
