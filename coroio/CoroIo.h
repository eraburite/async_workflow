#pragma once

// coroio 门面：聚合全部跨平台公开头。
// 平台后端（platform/IoUringProvider.h、platform/IoRingProvider.h）故意不在门面中，
// 避免引入 liburing / ioringapi.h 的编译期硬依赖；需要时显式 include。

#include "coroio/AsyncOp.h"
#include "coroio/AsyncSemaphore.h"
#include "coroio/AsyncWrite.h"
#include "coroio/CoroTask.h"
#include "coroio/EventLoop.h"
#include "coroio/EventLoopGroup.h"
#include "coroio/IAsyncProvider.h"
#include "coroio/ThreadPoolProvider.h"
