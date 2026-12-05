#pragma once

// base 层门面：便利聚合。单件用途可直接 include 对应头。
#include "base/CompilerHints.h"
#include "base/Distance.h"
#include "base/IEventPump.h"
#include "base/LifetimeGuard.h"
#include "base/Log.h"
#include "base/LruCache.h"
#include "base/Random.h"
#include "base/Stopwatch.h"
#include "base/TSynchronize.h"
#include "base/ThreadAffinity.h"
#include "base/Trie.h"
#include "base/UniqueVector.h"
#include "base/queue/CircularQueue.h"
#include "base/queue/ThreadSafeDeQueue.h"
#include "base/queue/TPriorityQueue.h"
#include "base/queue/TRingBufferQueue.h"
