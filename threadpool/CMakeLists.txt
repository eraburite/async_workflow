# threadpool —— Tp::threadpool，依赖 base
add_library(threadpool STATIC
    ThreadPool.h
    ThreadPool.cpp
    ThreadPoolConfig.h
    ThreadPoolConfig.cpp
    IDispatchStrategy.h
    ISchedulingStrategy.h
    IScalingStrategy.h
    IThreadPoolMediator.h
    ITaskForwardProxy.h
    IThreadVisitor.h
    WorkerSnapshot.h
    strategies/RoundRobinStrategy.h
    strategies/RoundRobinStrategy.cpp
    strategies/HashStripingStrategy.h
    strategies/HashStripingStrategy.cpp
    strategies/LeastLoadStrategy.h
    strategies/LeastLoadStrategy.cpp
    strategies/DefaultSchedulingStrategy.h
    strategies/DefaultSchedulingStrategy.cpp
    strategies/LifoSchedulingStrategy.h
    strategies/LifoSchedulingStrategy.cpp
    strategies/PrioritySchedulingStrategy.h
    strategies/PrioritySchedulingStrategy.cpp
    strategies/RingBufferSchedulingStrategy.h
    strategies/RingBufferSchedulingStrategy.cpp
    strategies/DefaultScalingStrategy.h
    strategies/DefaultScalingStrategy.cpp
    detail/MyTask.h
    detail/TPriority.h
    detail/LivedThreadBase.h
    detail/LivedThreadBase.cpp
    detail/StableThread.h
    detail/StableThread.cpp
    detail/VariableThread.h
    detail/VariableThread.cpp
)
add_library(Tp::threadpool ALIAS threadpool)

target_include_directories(threadpool PUBLIC
    "$<BUILD_INTERFACE:${CMAKE_SOURCE_DIR}>"
    "$<INSTALL_INTERFACE:include>"
)
target_compile_features(threadpool PUBLIC cxx_std_20)
target_link_libraries(threadpool PUBLIC Tp::base)
