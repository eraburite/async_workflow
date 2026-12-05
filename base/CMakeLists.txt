# base —— 通用基础设施（tpbase / Tp::base）
find_package(Threads REQUIRED)

option(TP_ENABLE_SPDLOG "Use spdlog in base/Log.h when headers are available" ON)

if(MSVC)
    set(TP_COMPILER_MSVC_VALUE 1)
else()
    set(TP_COMPILER_MSVC_VALUE 0)
endif()
if(TP_ENABLE_SPDLOG)
    set(TP_ENABLE_SPDLOG_VALUE 1)
else()
    set(TP_ENABLE_SPDLOG_VALUE 0)
endif()

add_library(tpbase STATIC
    Base.h
    CompilerHints.h
    Distance.h
    IEventPump.h
    LifetimeGuard.h
    Log.h
    LruCache.h
    Random.h
    Stopwatch.h
    TSynchronize.h
    ThreadAffinity.h
    Trie.h
    UniqueVector.h
    queue/CircularQueue.h
    queue/ThreadSafeDeQueue.h
    queue/TPriorityQueue.h
    queue/TRingBufferQueue.h
)
add_library(Tp::base ALIAS tpbase)
# 构树内外目标名一致：导出后为 Tp::base（而非 Tp::tpbase）。
set_target_properties(tpbase PROPERTIES EXPORT_NAME base)

target_include_directories(tpbase PUBLIC
    "$<BUILD_INTERFACE:${CMAKE_SOURCE_DIR}>"
    "$<INSTALL_INTERFACE:include>"
)
target_compile_features(tpbase PUBLIC cxx_std_20)

# 纯宏/内联头文件要求库与消费方看到同一套宏，故全部 PUBLIC 且无 BUILD_INTERFACE。
target_compile_definitions(tpbase PUBLIC
    TP_COMPILER_MSVC=${TP_COMPILER_MSVC_VALUE}
    TP_ENABLE_SPDLOG=${TP_ENABLE_SPDLOG_VALUE}
    $<$<CXX_COMPILER_ID:MSVC>:_CRT_SECURE_NO_WARNINGS>
)
target_compile_options(tpbase PUBLIC $<$<CXX_COMPILER_ID:MSVC>:/utf-8>)
target_link_libraries(tpbase PUBLIC Threads::Threads)

if(TP_ENABLE_SPDLOG AND EXISTS "${CMAKE_SOURCE_DIR}/external/include/spdlog")
    target_include_directories(tpbase PUBLIC "$<BUILD_INTERFACE:${CMAKE_SOURCE_DIR}/external/include>")
endif()

if(WIN32)
    target_sources(tpbase PRIVATE
        platform/EventPump_win32.cpp
        platform/ThreadAffinity_win.cpp
    )
else()
    target_sources(tpbase PRIVATE
        platform/EventPump_epoll.cpp
        platform/ThreadAffinity_posix.cpp
    )
endif()
