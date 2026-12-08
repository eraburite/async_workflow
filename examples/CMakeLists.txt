# 20 个示例；三模块集成示例带断言，注册为 ctest 用例。
function(async_workflow_example name source)
    add_executable(${name} ${source})
    target_link_libraries(${name} PRIVATE
        Tp::base Tp::threadpool Tp::dagflow Tp::coroio
    )
    set_target_properties(${name} PROPERTIES
        RUNTIME_OUTPUT_DIRECTORY "${ARTIFACT_OUTPUT_DIR}"
    )
endfunction()

async_workflow_example(threadpool_basic threadpool_basic.cpp)
async_workflow_example(threadpool_visitor threadpool_visitor.cpp)
async_workflow_example(threadpool_strategies threadpool_strategies.cpp)
async_workflow_example(threadpool_mandelbrot threadpool_mandelbrot.cpp)
async_workflow_example(threadpool_mergesort threadpool_mergesort.cpp)
async_workflow_example(threadpool_monitor threadpool_monitor.cpp)

async_workflow_example(dagflow_basic dagflow_basic.cpp)
async_workflow_example(dagflow_groups dagflow_groups.cpp)
async_workflow_example(dagflow_monitor dagflow_monitor.cpp)
async_workflow_example(dagflow_async dagflow_async.cpp)
async_workflow_example(dagflow_ann dagflow_ann.cpp)
async_workflow_example(dagflow_timeout dagflow_timeout.cpp)
async_workflow_example(dagflow_control dagflow_control.cpp)
async_workflow_example(dagflow_dump dagflow_dump.cpp)
async_workflow_example(dagflow_mutable dagflow_mutable.cpp)

async_workflow_example(coroio_demo coroio_demo.cpp)
async_workflow_example(coroio_shard coroio_shard.cpp)
async_workflow_example(coroio_iouring_demo coroio_iouring_demo.cpp)
async_workflow_example(coroio_ioring_demo coroio_ioring_demo.cpp)

async_workflow_example(integration_async_io integration_async_io.cpp)
if(BUILD_TESTS)
    add_test(NAME integration_async_io COMMAND integration_async_io)
endif()
