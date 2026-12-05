# google benchmark 套件。默认关闭，用 -DBUILD_BENCHMARKS=ON 打开。
function(async_workflow_bench target source)
    add_executable(${target} ${source})
    target_link_libraries(${target} PRIVATE
        benchmark::benchmark
        Tp::base Tp::threadpool Tp::dagflow Tp::coroio
    )
    set_target_properties(${target} PROPERTIES
        RUNTIME_OUTPUT_DIRECTORY "${ARTIFACT_OUTPUT_DIR}"
    )
endfunction()

async_workflow_bench(base_benchmark base_bench.cpp)
async_workflow_bench(threadpool_benchmark threadpool_bench.cpp)
async_workflow_bench(dagflow_benchmark dagflow_bench.cpp)
async_workflow_bench(coroio_benchmark coroio_bench.cpp)
