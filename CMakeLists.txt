cmake_minimum_required(VERSION 3.22)

project(async_workflow_dev VERSION 1.0.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

option(BUILD_TESTS "Build gtest suites" ON)
option(BUILD_BENCHMARKS "Build google benchmark suites" OFF)
option(BUILD_EXAMPLES "Build examples" ON)
option(TP_INSTALL "Generate install/EXPORT rules" ON)
option(TP_ENABLE_SPDLOG "Use spdlog in base/Log.h when headers are available" ON)
option(TP_INSTALL_SPDLOG "Install bundled external/include/spdlog when available" ON)

# 第三方依赖优先使用本机已解压源码（离线环境），否则由 FetchContent 下载。
# 例：-DTP_GTEST_SOURCE_DIR=D:/assimp/contrib/gtest
set(TP_GTEST_SOURCE_DIR "" CACHE PATH "Local googletest source dir (optional)")
set(TP_BENCHMARK_SOURCE_DIR "" CACHE PATH "Local google benchmark source dir (optional)")

set(TP_PACKAGE_VERSION "${PROJECT_VERSION}" CACHE STRING "Package version for find_package")
set(ARTIFACT_OUTPUT_DIR "${CMAKE_BINARY_DIR}/artifacts" CACHE PATH "Runtime artifact output directory")

include(CTest)

add_subdirectory(base)
add_subdirectory(threadpool)
add_subdirectory(dagflow)
add_subdirectory(coroio)

# 构建期生成的运行产物路径宏（源码树与安装树同构，故只在构建期使用）。
configure_file(config/artifact.hpp.in "${CMAKE_BINARY_DIR}/generated/artifact.hpp" @ONLY)

if(BUILD_TESTS OR BUILD_BENCHMARKS)
    include(FetchContent)
    set(FETCHCONTENT_QUIET OFF)
    if(BUILD_TESTS)
        if(TP_GTEST_SOURCE_DIR)
            FetchContent_Declare(googletest SOURCE_DIR "${TP_GTEST_SOURCE_DIR}")
        else()
            FetchContent_Declare(googletest
                URL https://github.com/google/googletest/archive/refs/tags/v1.18.0.tar.gz)
        endif()
        set(GOOGLETEST_VERSION 1.18.0)  # 老版本 gtest 的 CMakeLists 需要该变量
        set(gtest_force_shared_crt ON CACHE BOOL "" FORCE)
        # gtest 只是构建期依赖；不向本工程安装前缀投递 gtest/gmock 头文件与库。
        set(INSTALL_GTEST OFF CACHE BOOL "" FORCE)
        set(BUILD_GMOCK OFF CACHE BOOL "" FORCE)
        FetchContent_MakeAvailable(googletest)
    endif()
    if(BUILD_BENCHMARKS)
        if(TP_BENCHMARK_SOURCE_DIR)
            FetchContent_Declare(benchmark SOURCE_DIR "${TP_BENCHMARK_SOURCE_DIR}")
        else()
            FetchContent_Declare(benchmark
                URL https://github.com/google/benchmark/archive/refs/tags/v1.10.0.tar.gz)
        endif()
        set(BENCHMARK_ENABLE_TESTING OFF CACHE BOOL "" FORCE)
        set(BENCHMARK_ENABLE_GTEST_TESTS OFF CACHE BOOL "" FORCE)
        set(BENCHMARK_ENABLE_INSTALL OFF CACHE BOOL "" FORCE)
        set(BENCHMARK_ENABLE_WERROR OFF CACHE BOOL "" FORCE)
        FetchContent_MakeAvailable(benchmark)
    endif()
endif()

if(BUILD_TESTS)
    enable_testing()
    add_subdirectory(tests)
    add_executable(smoke_tests tests/smoke.cpp)
    target_include_directories(smoke_tests PRIVATE "${CMAKE_BINARY_DIR}/generated")
    target_link_libraries(smoke_tests PRIVATE Tp::base Tp::threadpool Tp::dagflow Tp::coroio)
    set_target_properties(smoke_tests PROPERTIES RUNTIME_OUTPUT_DIRECTORY "${ARTIFACT_OUTPUT_DIR}")
endif()

if(BUILD_BENCHMARKS)
    add_subdirectory(benchmarks)
endif()

if(BUILD_EXAMPLES)
    add_subdirectory(examples)
endif()

if(TP_INSTALL)
    include(GNUInstallDirs)
    include(CMakePackageConfigHelpers)

    install(TARGETS tpbase threadpool dagflow coroio
        EXPORT async_workflow_devTargets
        RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR}
        LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR}
        ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR}
        INCLUDES DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}
    )

    # 源码树与安装树同构；platform/ 后端头按 CMake 探测结果单独投递。
    install(DIRECTORY base threadpool dagflow coroio
        DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}
        FILES_MATCHING PATTERN "*.h" PATTERN "platform" EXCLUDE
    )

    # spdlog 是可选内联依赖：存在时才随包投递，保证消费方无 spdlog 时仍能安全回落 printf。
    if(TP_INSTALL_SPDLOG AND EXISTS "${CMAKE_SOURCE_DIR}/external/include/spdlog")
        install(DIRECTORY "${CMAKE_SOURCE_DIR}/external/include/spdlog"
            DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}
        )
    endif()

    install(EXPORT async_workflow_devTargets
        FILE async_workflow_devTargets.cmake
        NAMESPACE Tp::
        DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/async_workflow_dev
    )

    configure_package_config_file(
        config/async_workflow_devConfig.cmake.in
        "${CMAKE_CURRENT_BINARY_DIR}/async_workflow_devConfig.cmake"
        INSTALL_DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/async_workflow_dev
    )
    write_basic_package_version_file(
        "${CMAKE_CURRENT_BINARY_DIR}/async_workflow_devConfigVersion.cmake"
        VERSION ${TP_PACKAGE_VERSION}
        COMPATIBILITY SameMajorVersion
    )
    install(FILES
        "${CMAKE_CURRENT_BINARY_DIR}/async_workflow_devConfig.cmake"
        "${CMAKE_CURRENT_BINARY_DIR}/async_workflow_devConfigVersion.cmake"
        DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/async_workflow_dev
    )
endif()

# 风格基线：clang-format 18（WSL）。版本不符只告警，不阻断构建；找不到时给出明确提示。
find_program(CLANG_FORMAT_EXE NAMES clang-format clang-format-18 clang-format-19)
if(CLANG_FORMAT_EXE)
    execute_process(
        COMMAND "${CLANG_FORMAT_EXE}" --version
        OUTPUT_VARIABLE CLANG_FORMAT_VERSION_OUTPUT
        OUTPUT_STRIP_TRAILING_WHITESPACE
        ERROR_QUIET
    )
    if(NOT CLANG_FORMAT_VERSION_OUTPUT MATCHES "version 18\\.")
        message(WARNING "clang-format baseline is 18 (found: ${CLANG_FORMAT_VERSION_OUTPUT}); formatting may differ")
    endif()
    file(GLOB_RECURSE FORMAT_SOURCES CONFIGURE_DEPENDS
        "${CMAKE_SOURCE_DIR}/base/*.h" "${CMAKE_SOURCE_DIR}/base/*.cpp"
        "${CMAKE_SOURCE_DIR}/threadpool/*.h" "${CMAKE_SOURCE_DIR}/threadpool/*.cpp"
        "${CMAKE_SOURCE_DIR}/dagflow/*.h" "${CMAKE_SOURCE_DIR}/dagflow/*.cpp"
        "${CMAKE_SOURCE_DIR}/coroio/*.h" "${CMAKE_SOURCE_DIR}/coroio/*.cpp"
        "${CMAKE_SOURCE_DIR}/tests/*.h" "${CMAKE_SOURCE_DIR}/tests/*.hpp" "${CMAKE_SOURCE_DIR}/tests/*.cpp"
        "${CMAKE_SOURCE_DIR}/benchmarks/*.cpp"
        "${CMAKE_SOURCE_DIR}/examples/*.cpp"
    )
    add_custom_target(format
        COMMAND "${CLANG_FORMAT_EXE}" -i ${FORMAT_SOURCES}
        WORKING_DIRECTORY "${CMAKE_SOURCE_DIR}"
        COMMENT "Reformatting sources with ${CLANG_FORMAT_EXE}"
        VERBATIM
    )
else()
    add_custom_target(format
        COMMAND "${CMAKE_COMMAND}" -E echo "clang-format not found; install clang-format 18 to use --target format"
    )
endif()

message(STATUS "async_workflow_dev: C++20, tests=${BUILD_TESTS}, install=${TP_INSTALL}, artifacts=${ARTIFACT_OUTPUT_DIR}")
