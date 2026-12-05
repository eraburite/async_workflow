# gtest 测试套件。用例目的与已知缺口见 doc/TESTS.md。
function(async_workflow_gtest target source)
    add_executable(${target} ${source})
    target_link_libraries(${target} PRIVATE
        gtest_main
        Tp::base Tp::threadpool Tp::dagflow Tp::coroio
    )
    set_target_properties(${target} PROPERTIES
        RUNTIME_OUTPUT_DIRECTORY "${ARTIFACT_OUTPUT_DIR}"
    )
    add_test(NAME ${target} COMMAND ${target})
endfunction()

async_workflow_gtest(base_tests base_test.cpp)
async_workflow_gtest(threadpool_tests threadpool_test.cpp)
async_workflow_gtest(dagflow_tests dagflow_test.cpp)
async_workflow_gtest(coroio_tests coroio_test.cpp)
async_workflow_gtest(coroio_shard_tests coroio_shard_test.cpp)

# 原生后端测试：Linux 始终注册；运行时不支持（含内核禁用 io_uring）由用例自行 GTEST_SKIP。
if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    async_workflow_gtest(coroio_iouring_tests coroio_iouring_test.cpp)
    if(COROIO_LIBURING_LIBRARY AND COROIO_LIBURING_INCLUDE_DIR)
        target_include_directories(coroio_iouring_tests PRIVATE ${COROIO_LIBURING_INCLUDE_DIR})
        target_link_libraries(coroio_iouring_tests PRIVATE ${COROIO_LIBURING_LIBRARY})
    endif()
endif()

if(WIN32 AND COROIO_IO_RING_HEADER_FOUND)
    async_workflow_gtest(coroio_ioring_tests coroio_ioring_test.cpp)
endif()
