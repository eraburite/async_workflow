# dagflow —— DAG 计算调度层（STATIC 库）
# 唯一 include 根是工程根，源码内引用一律带模块前缀。

add_library(dagflow STATIC
    DagPipeline.cpp
    detail/DagScheduler.cpp
    nodes/BarrierTask.cpp
    nodes/ChoiceTask.cpp
    nodes/PredicateTask.cpp
    nodes/SomeTask.cpp
    nodes/TaskGroup.cpp
    monitor/DagAnalyzer.cpp
    monitor/DagDump.cpp
)
add_library(Tp::dagflow ALIAS dagflow)

target_include_directories(dagflow PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/..>
    $<INSTALL_INTERFACE:include>
)

target_link_libraries(dagflow PUBLIC Tp::threadpool)
if(TARGET Tp::base)
    target_link_libraries(dagflow PUBLIC Tp::base)
endif()

target_compile_features(dagflow PUBLIC cxx_std_20)
