// ThreadPool: escape-time Mandelbrot rendered as row bands by worker jobs.

#include <atomic>
#include <chrono>
#include <cstdint>
#include <future>
#include <iostream>
#include <memory>
#include <vector>

#include "base/Stopwatch.h"
#include "threadpool/ThreadPool.h"
#include "threadpool/ThreadPoolConfig.h"

namespace {

constexpr int kWidth = 120;
constexpr int kHeight = 80;
constexpr int kMaxIter = 128;

int EscapeIterations(double cx, double cy) {
    double zx = 0.0;
    double zy = 0.0;
    for (int i = 0; i < kMaxIter; ++i) {
        const double xx = zx * zx - zy * zy + cx;
        const double yy = 2.0 * zx * zy + cy;
        zx = xx;
        zy = yy;
        if (zx * zx + zy * zy > 4.0) {
            return i;
        }
    }
    return kMaxIter;
}

}  // namespace

int main() {
    ThreadPoolConfig cfg;
    cfg.MinThreadCount(4).MaxThreadCount(4).EnableMonitor(false);
    ThreadPool pool(cfg);
    Stopwatch watch;

    const int bands = 8;
    auto pixels = std::make_shared<std::vector<std::uint8_t>>(
        static_cast<std::size_t>(kWidth * kHeight), 0);

    std::vector<std::future<void>> futures;
    futures.reserve(static_cast<std::size_t>(bands));
    for (int band = 0; band < bands; ++band) {
        futures.push_back(pool.SubmitJob([band, bands, pixels] {
            const int firstRow = band * kHeight / bands;
            const int lastRow = (band + 1) * kHeight / bands;
            for (int row = firstRow; row < lastRow; ++row) {
                const double cy = 1.2 - 2.4 * static_cast<double>(row) / (kHeight - 1);
                for (int col = 0; col < kWidth; ++col) {
                    const double cx = -2.0 + 3.0 * static_cast<double>(col) / (kWidth - 1);
                    const int iterations = EscapeIterations(cx, cy);
                    (*pixels)[static_cast<std::size_t>(row * kWidth + col)] =
                        static_cast<std::uint8_t>(iterations);
                }
            }
        }));
    }
    for (auto& future : futures) {
        future.get();
    }

    std::int64_t checksum = 0;
    bool interiorSeen = false;
    bool exteriorSeen = false;
    for (std::uint8_t value : *pixels) {
        checksum += value;
        if (value == kMaxIter) {
            interiorSeen = true;
        } else if (value == 0) {
            exteriorSeen = true;
        }
    }
    const bool ok = (pixels->size() == static_cast<std::size_t>(kWidth * kHeight) && checksum > 0 &&
                     interiorSeen && exteriorSeen);

    std::cout << "image=" << kWidth << "x" << kHeight << " bands=" << bands
              << " checksum=" << checksum << " interior=" << (interiorSeen ? 1 : 0)
              << " exterior=" << (exteriorSeen ? 1 : 0) << " ok=" << (ok ? 1 : 0)
              << " elapsedMs=" << watch.elapsedMs() << "\n";
    pool.Shutdown(ThreadPoolShutdownMode::eGraceful);
    return ok ? 0 : 1;
}
