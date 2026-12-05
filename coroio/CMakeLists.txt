# coroio：C++20 协程 + 事件驱动的异步 IO 层。
# include 根固定为工程根，所有项目内引用均带模块前缀。

find_package(Threads REQUIRED)
include(CheckIncludeFileCXX)
include(CheckCXXSourceCompiles)

add_library(coroio STATIC
    EventLoop.cpp
    EventLoopGroup.cpp
    platform/IoUringProvider.cpp
    platform/IoRingProvider.cpp
)
add_library(Tp::coroio ALIAS coroio)

target_include_directories(coroio PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/..>
    $<INSTALL_INTERFACE:include>
)
target_compile_features(coroio PUBLIC cxx_std_20)
target_link_libraries(coroio PUBLIC Tp::threadpool Threads::Threads)

# 两个平台后端始终以"安全不可用"形式参与编译；只有探测成功才启用原生实现。
# 这样探测失败时对外行为等同于默认线程池后端，且不会让构建失败。
if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    find_library(COROIO_LIBURING_LIBRARY NAMES uring)
    find_path(COROIO_LIBURING_INCLUDE_DIR NAMES liburing.h)
    if(COROIO_LIBURING_LIBRARY AND COROIO_LIBURING_INCLUDE_DIR)
        target_compile_definitions(coroio PRIVATE COROIO_HAS_IO_URING=1)
        target_include_directories(coroio PRIVATE ${COROIO_LIBURING_INCLUDE_DIR})
        target_link_libraries(coroio PRIVATE ${COROIO_LIBURING_LIBRARY})
        if(TP_INSTALL)
            install(FILES platform/IoUringProvider.h DESTINATION include/coroio/platform)
        endif()
        message(STATUS "coroio: io_uring backend enabled")
    else()
        message(STATUS "coroio: liburing not found, io_uring backend falls back")
    endif()
elseif(WIN32)
    # ioringapi.h 依赖 windows.h 先定义目标架构；直接 include 会误报 "No Target Architecture"。
    unset(COROIO_IO_RING_HEADER_FOUND CACHE)
    check_cxx_source_compiles("
        #include <windows.h>
        #include <ioringapi.h>
        int main() { return 0; }
    " COROIO_IO_RING_HEADER_FOUND)
    if(COROIO_IO_RING_HEADER_FOUND)
        target_compile_definitions(coroio PRIVATE COROIO_HAS_IO_RING=1)
        if(TP_INSTALL)
            install(FILES platform/IoRingProvider.h DESTINATION include/coroio/platform)
        endif()
        message(STATUS "coroio: I/O Ring header found, runtime detection enabled")
    else()
        message(STATUS "coroio: ioringapi.h not found, I/O Ring backend falls back")
    endif()
endif()
