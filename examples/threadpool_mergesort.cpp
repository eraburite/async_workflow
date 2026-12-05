// ThreadPool: bottom-up parallel merge sort (sort chunks, then merge in rounds).

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <future>
#include <iostream>
#include <memory>
#include <numeric>
#include <vector>

#include "base/Stopwatch.h"
#include "threadpool/ThreadPool.h"
#include "threadpool/ThreadPoolConfig.h"

namespace {

using Ints = std::vector<int>;

void Merge(const Ints& src, Ints& dst, std::size_t left, std::size_t mid, std::size_t right) {
    std::size_t i = left;
    std::size_t j = mid;
    std::size_t out = left;
    while (i < mid && j < right) {
        dst[out++] = (src[i] <= src[j]) ? src[i++] : src[j++];
    }
    while (i < mid) {
        dst[out++] = src[i++];
    }
    while (j < right) {
        dst[out++] = src[j++];
    }
}

}  // namespace

int main() {
    const std::size_t n = 40000;
    const std::size_t chunks = 8;
    ThreadPoolConfig cfg;
    cfg.MinThreadCount(4).MaxThreadCount(4).EnableMonitor(false);
    ThreadPool pool(cfg);
    Stopwatch watch;

    Ints data(n);
    unsigned int state = 12345u;
    for (std::size_t i = 0; i < n; ++i) {
        state = state * 1103515245u + 12345u;
        data[i] = static_cast<int>((state >> 8) % 100000u);
    }
    Ints reference = data;
    std::sort(reference.begin(), reference.end());

    auto source = std::make_shared<Ints>(data);
    auto target = std::make_shared<Ints>(n);

    // Phase 1: sort every chunk concurrently.
    std::vector<std::future<void>> futures;
    futures.reserve(chunks);
    for (std::size_t c = 0; c < chunks; ++c) {
        const std::size_t begin = c * n / chunks;
        const std::size_t end = (c + 1) * n / chunks;
        futures.push_back(pool.SubmitJob([source, begin, end] {
            std::sort(source->begin() + static_cast<std::ptrdiff_t>(begin),
                      source->begin() + static_cast<std::ptrdiff_t>(end));
        }));
    }
    for (auto& future : futures) {
        future.get();
    }

    // Phase 2: merge adjacent runs in parallel rounds; no job waits on another job.
    for (std::size_t width = n / chunks; width < n; width *= 2) {
        futures.clear();
        for (std::size_t left = 0; left < n; left += 2 * width) {
            const std::size_t mid = std::min(left + width, n);
            const std::size_t right = std::min(left + 2 * width, n);
            if (mid >= right) {
                continue;
            }
            futures.push_back(pool.SubmitJob(
                [source, target, left, mid, right] { Merge(*source, *target, left, mid, right); }));
        }
        for (auto& future : futures) {
            future.get();
        }
        source.swap(target);
    }

    const bool sorted = std::is_sorted(source->begin(), source->end());
    const bool sameMultiset = (*source == reference);
    const std::int64_t checksum = std::accumulate(source->begin(), source->end(),
                                                  std::int64_t{0});

    std::cout << "n=" << n << " chunks=" << chunks << " sorted=" << (sorted ? 1 : 0)
              << " matchesSerial=" << (sameMultiset ? 1 : 0) << " checksum=" << checksum
              << " elapsedMs=" << watch.elapsedMs() << "\n";
    pool.Shutdown(ThreadPoolShutdownMode::eGraceful);
    return (sorted && sameMultiset) ? 0 : 1;
}
