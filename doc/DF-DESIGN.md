# dagflow设计文档

> 有向无环图（DAG）计算调度框架｜C++20｜依赖：本项目`threadpool`｜平台：Windows/Linux(WSL)
>
> 以本项目`threadpool`为执行引擎，并按`threadpool`的分层规范组织模块边界。

---

## 1. 定位与设计原则

dagflow解决的核心问题：**把"带依赖关系的计算任务集合"描述成DAG，并高效、可观测地并行执行**。
依赖任务顺序执行、无依赖任务并发执行，底层调度全部落在`threadpool`上。
五条设计原则：

1. **语义化命名**：`Dag*`/`Task*`前缀表达图调度概念，命名直接体现职责；
2. **任务零调度状态**：剩余依赖数、完成标志、后继索引放在调度器每次运行的临时表中——任务对象可重复执行（不携带调度状态），**全框架零friend**；任务由流水线以`unique_ptr`独占持有（`addTask`只新建对象），**不提供注册外部任务实例的API**；
3. **组合优于继承**：拦截器用函数对象（`TaskInterceptor`），谓词/选择器用`std::function`，不虚基类化；引擎选择用枚举（`ScheduleMode`）而非派生多态；
4. **职责单一、拒绝代理类**：参数/消息/周期任务/监控全部归`DagPipeline`一个门面，不设六套`*Manager`；
5. **统一监控**：图级`DagReport`+池级`ThreadPoolStatistics`+`tplog`日志，一条通道。

## 2. 分层架构

```
┌────────────────────────────────────────────────────────────────┐
│门面层DagFlow.h（唯一入口）·DagPipeline（构图+执行+监控）│
├────────────────────────────────────────────────────────────────┤
│接口层IDagTask·IPeriodicJob·DagStatus·ScheduleMode·│
│TimeoutStrategy（经DagTask.h暴露）——三方扩展点│
├────────────────────────────────────────────────────────────────┤
│实现层DagTask/PeriodicJob核心基类与机制│
│TaskGroup/ChoiceTask/PredicateTask/│
│SomeTask/BarrierTask组合模式构件│
│DagScheduler/RunContext/RunControl/TaskInterceptor│
│DagReport/RunCounters/DagAnalyzer/DagDump/│
│TimingRecorder调度与监控│
│ParamStore/MessageQueue黑板与消息│
├────────────────────────────────────────────────────────────────┤
│执行引擎threadpool：工作窃取·策略调度·动态伸缩·统计·日志│
└────────────────────────────────────────────────────────────────┘
```

依赖方向自上而下单向；`dagflow`为STATIC库，`target_link_libraries(x PRIVATE dagflow)`自动传递`threadpool`依赖。

## 3. 核心概念速览

|概念|类型|一句话职责|
|---|---|---|
|`IDagTask`/`DagTask`|接口/基类|任务契约/契约+构图数据（前驱、名字、超时）|
|`DagPipeline`|门面|构图、执行、参数、拦截、控制、监控的唯一入口|
|`RunContext`|值对象|把池/参数/统计/控制注入任务的执行上下文|
|`DagScheduler`|静态工具|Wave/Dynamic双模式调度，状态放临时表|
|`RunControl`|共享标志|cancel/yield/resume的跨线程控制点|
|`TaskInterceptor`|函数对象对|beforeRun/afterRun横切钩子|
|`ParamStore`|容器|类型安全黑板（type_index校验）|
|`MessageQueue<T>`|容器|线程安全消息队列+topic注册|
|`TaskGroup`族|组合构件|组/单选/谓词/多数/栅栏|
|`DagReport`族|监控|报告、计数器、结构分析、DOT导出、计时记录|

## 4. 关键机制设计

### 4.1 调度（DagScheduler）

- 图校验：依赖未注册→报错（校验发生在`execute`内建临时表时，`addTask`/`addChild`阶段不做）；
- 环检测：Wave轮间无就绪且未全部完成/Dynamic无零依赖入口→`cycle detected`；
- **Wave模式**：每轮收集`pendingDeps==0`的就绪任务并行提交、整轮收齐future后传播依赖。开销低、行为直观，适合批式DAG；
- **Dynamic模式**：完成回调中立即递减后继计数并派发新就绪任务，无整轮同步点。
  关键路径延迟更低，适合任务耗时差异大、有长尾的图。
  生命周期强化：节点表/holder/ctx全部堆化或值捕获，取消提前返回时在途回调依旧安全。

### 4.2 元素级超时

`DagTask::setTimeout(ms,strategy)`；调度器对配置了超时的任务改为"执行体入池+调度方`wait_for`"，超时后按策略分流：

|策略|行为|
|---|---|
|`AsError`|返回`timed out`错误并中止后续调度（执行体后台收尾）。**代码缺省值**|
|`HoldByPipeline`|视同成功继续调度下游，但**execute结束前统一等待收尾**|
|`NoHold`|直接放行，任务后台自然结束（不推荐，依赖池优雅关闭兜底）|

统计口径：**超时的节点本身不计`skipped`**（`skipped`只统计未派发/未完成的余额）；
若超时节点的执行体仍在后台跑完，`executeTask`仍会把它计入completed/failed——同一节点因此可能同时贡献"超时失败"与"后台完成"两个数，
`started`与`completed+failed+skipped`在超时+后台收尾场景下可能不相等，这是刻意保留的口径（报告据此能看出"已放行但最终跑完"）。

### 4.3 运行控制（cancel/yield/resume/协作式hold）

`RunControl`（shared_ptr注入每个RunContext）：

- `cancel()`：停止派发新任务；正在执行的任务自然收尾；`execute`返回code`-2`；下一次`execute()`开始时标志自动重置；
  **两种模式的收敛力度不同**：Wave在每轮检查点后显式判`cancelled`并立即返回`-2`（不再提交当轮剩余）；
  Dynamic的派发点只做`checkpoint()`（它只阻塞`yield`，不阻塞`cancel`），取消置位后当轮已在提交路径上的任务仍可能被提交，
  随后依靠完成回调把状态收敛为`aborted`——因此动态模式下"取消"是"尽快停"而非"立刻停"；
- `yield()/resume()`：仅暂停**派发点**（轮间检查点/后继提交前），不打断执行中任务；
- 协作式长任务：任务体内轮询`ctx.cancelled()`退出循环。

### 4.4 可视化导出

- `DagDump::toDot(roots,os,perf?)`：输出Graphviz DOT；`TaskGroup`递归渲染为`subgraph cluster`（含内部边），任务名做DOT标识符净化，超时配置标注到label；
- `TimingRecorder`：生成采集拦截器，`snapshot()`得到`{任务名→累计耗时/次数}`，传入toDot后渲染为`avg us x count`标签；
- 便捷入口：`DagPipeline::dump(ostream)`。

### 4.5 统一监控（两级+一通道）

```
图级DagReport（lastReport/setReportCallback）
started/completed/failed/skipped、wall/avg/max任务耗时、maxParallelism（DagAnalyzer）
池级ThreadPoolStatistics（threadpool原生，poolStatistics()直通）
提交/完成/失败/取消、执行与排队耗时、监控线程周期
LOGI通道tplog（LOGI/LOGE...，spdlog可选）——dagflow与threadpool同一日志系统
```

## 5. 数据与消息

- `ParamStore`：黑板模式。同名覆盖；`type_index`匹配+`static_pointer_cast`读取（无RTTI遍历）；数据建议非多态类型（static_assert约束）。
- `MessageQueue<T>`/`topicQueue<T>(topic)`：跨任务/跨流水线的线程安全数据通道；每个类型独立注册表，函数局部static保证线程安全惰性初始化。

## 6. 错误与异常策略

- 任务抛异常：在`executeTask`捕获→计入failed→该节点视为失败并中止下游；异常绝不冒泡出调度器（线程池层还有MyTask二次兜底）；
- `DagStatus`错误码约定：`-1`一般错误；`-2`取消；`-3`保留；
- 失败传播：Wave轮内收齐后返回；Dynamic立即abort派发、在途自然收尾。

## 7. 性能考量

|措施|说明|
|---|---|
|零friend/零dynamic_cast（框架路径）|dump的组识别用dynamic_cast，仅离线可视化调用，非热路径|
|调度状态临时表|每轮一次vector分配；任务对象不携带原子状态，缓存友好|
|RunContext值语义|6个成员（3裸指针+2`shared_ptr`+1个`bool m_nested`，64位下约8个指针宽度）拷贝捕获，替代共享可变状态加锁|
|统计全原子|started/completed/failed/skipped/耗时均relaxed原子+CAS峰值|
|拦截器集中在流水线|空列表时仅一次判空，无每任务vector分配|
|超时/后台任务生命周期|ctx/holder值拷贝或shared_ptr，杜绝悬垂引用|

## 8. 使用建议与已知约束

- 组为黑盒：外部不能依赖组内子任务（`execute`建表时按未注册依赖报错）；
- 组嵌套占池槽位（父占1线程等子完成）：嵌套深度应远小于池线程数；IO重场景用`ThreadPoolConfig::IoBound()`（动态扩容兜底）；
- 超时任务的执行体在超时后仍占用线程直到自然结束：确保任务自身可结束或可协作取消；
- `NoHold`与协作式hold组合使用需要调用方保证流水线销毁时机（池析构会等待收尾）；
- 多次`execute()`复用同一流水线对象：控制标志自动重置；参数/任务保留。

## 9. 代码目录结构

> 工程级的完整目录树以根[README.md](../README.md)为准，本节只展开dagflow。

```
dagflow/——最多一层子目录，子目录按"角色"而非"类型"划分
├── CMakeLists.txt  STATIC库；PUBLIC链接threadpool+tpbase
├── DagFlow.h  ★门面头（三方include"dagflow/DagFlow.h"即可，实测外部引用
│  全部只走这一颗头，故内部再分层对消费方零影响）
├── DagPipeline.h/.cpp  构图+执行入口（addTask/createParam模板在头；
│  execute/cancel/dump在.cpp）
├── IDagTask.h  任务抽象（run/setup/teardown）——三方扩展点
├── IPeriodicJob.h  周期任务抽象（tick/running/tickCount）
├── DagStatus.h  执行状态契约（success/fail/isOK/code/message）
├── ScheduleMode.h  调度模式（Wave/Dynamic）
├── DagTask.h  任务基类（IDagTask+前驱/名字/超时配置+operator>>）
├── PeriodicJob.h  周期任务机制（自建线程+条件变量，不依赖线程池）
├── RunContext.h  执行上下文（池/参数/统计/控制/拦截器5注入点+1个nested标记；
│  param<T>()/submitAsync/submitDetached/withNested/isNested/timed/cancelled，值语义可拷贝捕获）
├── TaskInterceptor.h  横切钩子（beforeRun/afterRun两个std::function）
├── DagReport.h  图级执行报告快照（含avgRunUs()、maxParallelism）
│  ——留在根：lastReport()返回，必然被命名（execute返回DagStatus）
├── ParamStore.h  类型安全黑板（type_index+static_pointer_cast，无dynamic_cast）
├── MessageQueue.h  消息队列+topicQueue<T>(name)主题注册表
│ ├── nodes/——内置组构件集（组合模式）：构图时按语义挑一个，
│ 与threadpool/strategies完全对应
│ ├── TaskGroup.h/.cpp  组任务（子DAG黑盒调度、setup/teardown级联、childTasks快照）
│ ├── ChoiceTask.h/.cpp  单选组（select(ctx,count)命中一个子任务）
│ ├── PredicateTask.h/.cpp  谓词组（addMatched(pred)命中集合执行，可串行）
│ ├── SomeTask.h/.cpp  多数组（threshold个完成即返回，其余后台收尾）
│ └── BarrierTask.h/.cpp  栅栏（等待n个参与者到达）
│ ├── monitor/——可选的诊断与可视化：整套接入或都不接
│ ├── DagAnalyzer.h/.cpp  结构分析（最长路径分层→最大并发度/深度，含环防护）
│ ├── DagDump.h/.cpp  Graphviz DOT导出（组递归cluster、标识符净化、perf标签）
│ └── TimingRecorder.h  计时记录器（interceptor()采集钩子，snapshot()出PerfMap）
│ └── detail/——实现细节：不进门面、不保证跨版本兼容
│     ├── DagScheduler.h/.cpp  调度入口：临时表构建、Wave/Dynamic、超时分流、取消检查点、异常隔离
│     ├── RunControl.h  运行控制（cancel/yield/resume、checkpoint、reset）
│     └── RunCounters.h  原子计数器（started/completed/failed/skipped/totalRunUs/maxRunUs）
```

> 原`contrib/`（LruCache/Trie/Distance/Stopwatch/Random/UniqueVector）在dagflow
> 源码内零引用，属通用件，已迁至工程根`base/`（命名空间`dagflow::`→`tpbase::`），
> 即`base/LruCache.h`、`base/Trie.h`、`base/Distance.h`、`base/Stopwatch.h`、`base/Random.h`、
> `base/UniqueVector.h`；伞形头`Contrib.h`升级为整层门面`base/Base.h`。
> 分层判据见`doc/BASE-DESIGN.md`，打包布局见`doc/PACKAGING.md`。

关联目录（统一在工程根）：

```
tests/dagflow_test.cpp  gtest34用例（调度/组/超时/控制/监控/可视化，逐条说明见doc/TESTS.md§3）
tests/base_test.cpp  gtest26用例（原tools用例已随组件迁至base层自证）
benchmarks/dagflow_bench.cpp  benchmark（链式/扇出/Wave vs Dynamic）
examples/dagflow_basic.cpp  菱形DAG+黑板参数
examples/dagflow_groups.cpp  组/单选/谓词/多数
examples/dagflow_monitor.cpp  拦截器+报告回调+双层统计
examples/dagflow_async.cpp  submitAsync/栅栏/周期任务/消息主题
examples/dagflow_ann.cpp  分片最近邻（DistanceCalculator+map-reduce）
examples/integration_async_io.cpp  三模块集成：DAG编排+coroio协程落盘+双线程池分离
examples/dagflow_timeout.cpp  超时三策略
examples/dagflow_control.cpp  cancel/yield+resume/协作式hold
examples/dagflow_dump.cpp  Graphviz导出+性能标注
examples/dagflow_mutable.cpp  运行期动态扇出（Mutable场景的模式化实现）
```

构建：

```bash
cmake -S . -B build
cmake --build build --target dagflow_tests dagflow_benchmark
```

## 10. 各类详细设计

### 10.1 接口层（模块根平铺）

#### IDagTask（IDagTask.h）

- **职责**：任务的最小抽象契约，只定义行为、不含任何数据成员。
- **接口**：`virtual DagStatus run(RunContext&)=0`；`setup()/teardown()`默认空实现（每次`execute()`前后各调用一次）。
- **设计要点**：接口本身不绑定基类，但`DagPipeline::addTask`要求`is_base_of_v<DagTask,T>`（`TaskGroup::addChild`同）——**进入图的节点必须继承`DagTask`**；
  直接实现`IDagTask`只适用于自行管理生命周期的场景。`run`携带`RunContext&`而非返回后由框架注入——这是消除friend与双持状态的关键：任务永远不需要回指流水线。

#### DagStatus（DagStatus.h）

- **职责**：跨层传递的执行状态契约。
- **构成**：`int m_code`（0成功）+`std::string m_message`；工厂`success()/fail(msg,code=-1)`。
- **约定**：`-2`取消、`-3`保留；调用方按`isOK()`分流。值语义、可安全跨线程搬运。

#### ScheduleMode（ScheduleMode.h）

- **职责**：调度模式契约（`Wave`/`Dynamic`）。独立成头文件使`DagPipeline.h`的默认实参无需引入整个调度器。

#### IPeriodicJob（IPeriodicJob.h）

- **职责**：周期后台任务的抽象（`tick()/running()/tickCount()`），供监控系统按接口采集，机制由`dagflow/PeriodicJob.h`提供。

### 10.2 核心层（模块根平铺）

#### DagTask : IDagTask（DagTask.h）

- **职责**：用户继承的主基类=任务接口+**构图期数据**。
- **成员**：

|字段|语义|
|---|---|
|`m_predecessors:vector<DagTask*>`|前驱列表（构图期填充，调度器据此建后继索引）|
|`m_name:string`|任务名（作线程池routingKey、日志/报告/导出标识）|
|`m_timeoutMs:int`|超时毫秒（0=不限）|
|`m_timeoutStrategy:TimeoutStrategy`|超时策略（AsError/HoldByPipeline/NoHold）|

- **接口**：`addPredecessor()`（自环与空指针防御）、`setTimeout()`、`name()/setName()`；自由运算符`operator>>`（`(*a)>>b`语法糖）。
- **不变式**：**不含任何调度期状态**（剩余依赖数、完成标志在`DagScheduler::RunNode`）。由此获得：同树重复执行安全、多线程读构图无锁（构图后只读）、零friend。

#### PeriodicJob : IPeriodicJob（PeriodicJob.h）

- **职责**：`tick()`按`interval`周期执行的后台线程封装。
- **实现**：`atomic<bool> m_running`+`condition_variable`等待间隔（stop即时唤醒，不空转）；`tickCount()`原子计数供监控。
- **约束**：`tick()`运行在独立线程且无try/catch——抛异常会`std::terminate`，任务体必须自兜；析构隐式`stop()`。
- 与`SomeTask`/超时后台任务共用一条生命周期原则：**后台收尾只引用shared_ptr/值拷贝**。

### 10.3 调度层（DagScheduler/RunControl在detail/，RunContext/TaskInterceptor在根）

#### RunContext（RunContext.h）

- **职责**：单次执行的统一上下文，把5个协作对象注入任务：`ThreadPool&`、`ParamStore&`、`shared_ptr<RunCounters>`、`shared_ptr<RunControl>`、`const vector<TaskInterceptor>*`（可空）；另含第6个成员 `bool m_nested`（默认 `false`），标记任务体内部派生的嵌套执行。
- **关键方法**：`param<T>(name)`（转发ParamStore）、`submitAsync<F>`（常规转线程池SubmitJob，routingKey="dag_async"；`m_nested` 为真时改走 `submitDetached`）、`submitDetached<F>`（静态：用独立 `std::thread` 运行并返回future，避免嵌套派发时单线程池自我饥饿，future析构不阻塞）、`withNested()`（返回 `m_nested=true` 的副本，由 `executeTask` 自动设置）、`isNested()`（查询标记）、`timed<F>`（started++→执行→微秒耗时accumulate；供调度器统一装配统计）、`cancelled()`协作检查。
- **值语义设计**（本框架生命周期设计的支点）：约8个指针宽（6个成员：3裸指针+2`shared_ptr`+1个`bool m_nested`），可安全**按值拷贝进任何脱离调度栈的后台闭包**——超时后台收尾（4.2）、SomeTask quorum、Dynamic取消在途回调都依赖它。
  被引用对象的存活由两条纪律保证：池在`DagPipeline`中**最后声明（最先析构并join全部worker）**；计数/控制为shared_ptr。

#### RunControl（RunControl.h）

- **职责**：cancel/yield跨线程标志+检查点。
- **实现**：`atomic<bool>`快速路径读（`cancelled()`无锁）+mutex/CV慢路径（`checkpoint()`暂停阻塞、resume/cancel唤醒）；`cancel()`时强制清除yielding（取消优先于暂停）；`reset()`支持多次execute。
- **检查点布放**（关键设计）：只放在**派发点**——Wave每轮开始（且先判"是否还有就绪任务"，全部完成后到达的取消不改写结果）、Dynamic每次submit前。绝不放在执行体内部，保证"暂停只拦派发、不打断执行"的语义。

#### TaskInterceptor（TaskInterceptor.h）

- **职责**：`beforeRun(const DagTask&)`/`afterRun(const DagTask&,const DagStatus&)`两个可空`std::function`。由`DagScheduler::executeTask`统一调用。
- **设计理由**：用函数对象替代六钩子虚类与每元素切面容器。钩子归流水线一份，空容器时仅一次指针判空，无逐任务堆分配。

#### DagScheduler（DagScheduler.h/.cpp）

- **职责**：唯一的调度执行器（无状态静态方法），头文件暴露`schedule(const vector<DagTask*>&,RunContext&,ScheduleMode)`（完整任务集）与`scheduleNode(DagTask*,RunContext&)`（单节点统一执行包装，供ChoiceTask/PredicateTask/SomeTask复用）。
- **内部结构（.cpp匿名namespace）**：

|结构|职责|
|---|---|
|`RunNode`|临时调度节点：`task/pendingDeps/successors[]/finished`|
|`PendingHolder`|HoldByPipeline future收集器（自带锁），schedule末尾`drain(status)`统一等待并把最终状态带出|
|`executeTask(task,ctx)`|拦截器+`ctx.timed`+双层catch的**单任务执行核心**；只吃指针和ctx值拷贝，可脱离调度栈|
|`applyTimeout(node,future,holder)`|超时分流层：无超时→直接取结果；有超时→调度线程`wait_for`，按策略返回|

- **Wave流程**：`while{扫就绪→checkpoint/取消检查→并行提交整轮→全部get（future抛异常也捕获归并）→失败则提前drain返回→传播pendingDeps--}`；退出时`executed<total`判环。提交循环带try/catch（池拒收时先收齐已提交future再返回，防nodes栈悬垂）。
- **Dynamic流程**：`nodes`移入`shared_ptr<Shared>`（堆化）→入口任务提交→完成回调 `finishOne`：锁内只做`inflight--`、状态收敛（取消/失败判定）与就绪后继收集→**锁外**派发后继→CV通知主线程；`completed++`不在锁内，而由`executeTask → timed → RunCounters::accumulate`在任务结束时完成；主线程`wait(inflight==0||aborted)`。
- **失败语义**：首个失败状态胜出；失败/取消后的剩余节点计入`skipped`。

### 10.4 组构件层（nodes/，组合模式）

#### TaskGroup（TaskGroup.h/.cpp）

- **职责**：子任务容器+子DAG黑盒调度器，取代GGroup/GCluster/GRegion三类。
- **成员**：`m_children:vector<unique_ptr<DagTask>>`（**独占子任务**，级联释放）；`m_mode:ScheduleMode`。
- **接口**：
  - `addChild<TTask>(deps,name,ctorArgs...)`（模板在头文件）——子图内依赖引用**已添加兄弟**；
  - `childTasks()`：裸指针快照（`DagDump`与`TaskGroup::run`使用；`ChoiceTask`直接用自己的children，`DagAnalyzer`只用`predecessors()`）；
  - `run()`=`DagScheduler::schedule(childTasks(),ctx,m_mode)`——递归复用同一调度器，子/孙任务自动纳入统计与拦截；
  - `setup()/teardown()`覆写为**级联**（子任务可为组，天然递归）。
- **约束**：组对父图是单节点（占1池槽位等子完成）；外部不能引用组内子任务（`execute`建表时的未注册依赖校验兜底）。

#### ChoiceTask : TaskGroup（ChoiceTask.h/.cpp）

- **职责**：互斥分支。纯虚`select(const RunContext&,size_t childCount)const→index`，可经ctx读参数做数据驱动；越界值=全部跳过（计入skipped并返回成功）。
- **实现**：对选中子任务走`schedule({child})`单节点路径——**复用统一执行包装**（拦截器/计时/异常隔离），避免旁路特化。子任务的setup/teardown由组级联完成，`run`不再重复调用。

#### PredicateTask : TaskGroup（PredicateTask.h/.cpp）

- **职责**：多路条件。`addMatched<T>(pred,deps,name...)`把`function<bool(const RunContext&)>`按**子任务对象**登记到`m_predicates`（unordered_map，与添加顺序解耦）；未登记谓词的子任务默认命中（允许`addChild`混用）。
- **实现**：run=过滤命中集→并行`schedule(matched)`或`setSequential(true)`时逐个单节点调度（保留统计装配）。未命中计入skipped。

#### SomeTask : TaskGroup（SomeTask.h/.cpp）

- **职责**：quorum。`threshold`个（1..childCount夹取）子任务结束即返回，返回值为已完成任务中的首个失败状态（全部成功则成功），其余继续后台。
- **实现**：全部子任务经`ctx.submitAsync`提交（**ctx按值捕获**——提前返回后在途子任务仍安全），共享`SomeProgress{mutex,cv,done,firstFailure}`计数与首个失败状态；CV等待达标。
- **注意**：execute返回≠全部子任务结束；流水线析构（池优雅关闭）保证收尾完整。

#### BarrierTask : DagTask（BarrierTask.h/.cpp）

- **职责**：把"图外异步future"汇聚成DAG中的一个同步节点（对接GFence语义）。
- **接口**：`attach(future<DagStatus>)`；`attachAsync<F>(ctx,func)`（`func()`的返回值被忽略、恒计success；只有抛出的异常经future传播）；`run`逐个`get()`归并失败（含future重抛异常），**清空句柄允许重复执行**。

### 10.5 监控层（monitor/）

#### RunCounters（RunCounters.h）

- **职责**：单次execute的原子计数器组：`started/completed/failed/skipped`+`totalRunUs/maxRunUs`；`accumulate(us,ok)`累加并CAS刷峰值。
- **归属**：`DagPipeline::execute`创建`shared_ptr<RunCounters>`→`runDynamic/SomeTask/超时收尾`共享同一实例；调度结束后`buildReport`快照为`DagReport`。
- **口径**：超时节点本身不计`skipped`（它已派发），未派发的后继才计入`skipped`；执行体后台真正结束时`executeTask`仍会把该节点计入completed/failed——同一节点因此可能同时贡献"超时失败"与"后台完成"两个数（见4.2）。

#### DagReport（DagReport.h）

- **职责**：不可变图级报告快照（wall/started/completed/failed/skipped/totalRunUs/maxRunUs/maxParallelism+`avgRunUs()`）。
- **产出路径**：`execute()`→`buildReport(counters,wallUs)`（含`DagAnalyzer`结构分析）→`publishReport()`（LOGI摘要+用户回调）。

#### DagAnalyzer（DagAnalyzer.h/.cpp）

- **职责**：静态图分析——最长路径分层`level=max(前驱level)+1`，最大层宽=最大并发度，层数=深度；`visiting`集合防环死循环。
- **复杂度**：O(V+E)，仅execute结束时调用一次（不进热路径）。
- **口径**：顶层图视角（组为单节点）。

#### DagDump（DagDump.h/.cpp）

- **职责**：DOT导出。`PerfInfo{totalUs,count}`/`PerfMap`类型内聚于此。
- **算法**：深度遍历roots（visited集防共享子图重复）；`TaskGroup`经`dynamic_cast`识别（**仅离线路径允许**）→递归`subgraph cluster_N`（前缀化命名空间隔离内部节点，内部边独立输出）；普通任务`[shape=box]`；label附超时配置与`avg us x count`；`sanitize()`净化节点**id**，`escapeLabel()`对任务名中的引号、反斜杠与换行做转义，label同样是合法DOT字符串。

#### TimingRecorder（TimingRecorder.h）

- **职责**：性能数据采集器。`interceptor()`返回一对`TaskInterceptor`：before记录起点、after累计`{任务名→totalUs/count}`。
- **实现**：共享`shared_ptr<Stats>`（mutex+双map：starts暂存/perf累计），多线程execute安全；`snapshot()`加锁拷贝供DagDump消费。
- **组合关系**：不侵入框架——只是"拦截器的标准消费者"。

### 10.6 数据层（模块根平铺）

#### ParamStore（ParamStore.h）

- **职责**：类型安全黑板。`create<T>(name,ctorArgs...)`以`Holder{type_index(typeid(T)),shared_ptr<void>}`入表（同名覆盖，旧对象引用计数安全释放）；`find<T>(name)`先比type_index再`static_pointer_cast`——**零dynamic_cast**；`static_assert(!is_polymorphic_v<T>)`约束非多态数据（提示正确用法）。

#### MessageQueue<T>（MessageQueue.h）

- **职责**：无界（底层`std::queue`）、阻塞`pop()`/非阻塞`tryPop()`的线程安全队列；`topicQueue<T>(name)`以函数局部static注册表实现按(类型,主题)惰性单例，替代GMessageManager一类。

### 10.7 门面（DagPipeline）

- **职责**：生命周期总控——持有`ThreadPoolConfig/vector<unique_ptr<DagTask>>/ParamStore/vector<TaskInterceptor>/vector<PeriodicJob*>/DagReport/reportCallback/RunControl/ThreadPool`（**池最后声明→最先析构**，成员销毁序与后台收尾安全性的关键，见10.3RunContext）。
- **execute(mode)**时序：`wallStart→counters新建→control.reset()→周期任务start→全根setup→DagScheduler::schedule→全根teardown→周期任务stop→buildReport(含analyze)→publishReport(LOGI+回调)`；失败额外LOGE。
- **控制转发**：`cancel/yield/resume/isCancelled`→`m_control`。
- **监控三出口**：`lastReport()`（同步读）、`setReportCallback(fn)`（execute尾同步回调）、`poolStatistics()`（直通线程池）。
- **可视化**：`dump(ostream)`=`DagDump::toDot(tasks(),os)`；带性能标注则直接用`TimingRecorder+DagDump::toDot(roots,os,&perf)`。
- **扩展**：`pool()`暴露底层池（高级用法：SubmitJob/ForeachThread亲和性设置）。

## 11. UML类图与时序图

> Mermaid语法，GitHub/VS Code Markdown Preview可直接渲染。

### 11.1 任务体系类图（接口→基类→组构件）

```mermaid
classDiagram
class IDagTask{
  <<interface>>
  +run(RunContext&) DagStatus*
  +setup()
  +teardown()
}
class DagTask{
  -vector~DagTask*~ m_predecessors
  -string m_name
  -int m_timeoutMs
  -TimeoutStrategy m_timeoutStrategy
  +addPredecessor(dep)
  +predecessors() vector~DagTask*~
  +setTimeout(ms,strategy)
  +name() string
  +setName(name)
}
class TaskGroup{
  #vector~unique_ptr(DagTask)~ m_children
  #ScheduleMode m_mode
  +addChild~T~(deps,name,args...) T*
  +childTasks() vector~DagTask*~
  +childCount() size_t
  +setScheduleMode(mode)
  +run(ctx) DagStatus
  +setup()
  +teardown()
}
class ChoiceTask{
  <<abstract>>
  +select(ctx,childCount) size_t*
  +run(ctx) DagStatus
}
class PredicateTask{
  -unordered_map~DagTask*,Predicate~ m_predicates
  -bool m_sequential
  +addMatched~T~(pred,deps,name) T*
  +setSequential(bool)
  +run(ctx) DagStatus
}
class IPeriodicJob{
  <<interface>>
  +tick()
  +running() bool
  +tickCount()
}
class PeriodicJob{
  +setInterval(ms)
  +tick()
  +running() bool
  +tickCount()
}
class SomeTask{
  -size_t m_threshold
  +run(ctx) DagStatus
}
class BarrierTask{
  +attach(future~DagStatus~)
  +attachAsync~F~(ctx,func)
  +run(ctx) DagStatus
}
class DagStatus{
  -int m_code
  -string m_message
  +success()$ DagStatus
  +fail(msg,code)$ DagStatus
  +isOK() bool
}
class TimeoutStrategy{
  <<enumeration>>
  AsError
  HoldByPipeline
  NoHold
}
class ScheduleMode{
  <<enumeration>>
  Wave
  Dynamic
}
IDagTask <|-- DagTask : 实现
DagTask <|-- TaskGroup : 继承
TaskGroup <|-- ChoiceTask : 继承
TaskGroup <|-- PredicateTask : 继承
TaskGroup <|-- SomeTask : 继承
DagTask <|-- BarrierTask : 继承
IPeriodicJob <|-- PeriodicJob : 实现
DagTask ..> DagStatus : 返回
DagTask ..> TimeoutStrategy : 配置
TaskGroup o-- "0..*" DagTask : m_children独占
TaskGroup ..> ScheduleMode : 子图模式
```

### 11.2 调度与上下文类图

```mermaid
classDiagram
class DagPipeline{
  -ThreadPoolConfig m_config
  -vector~unique_ptr(DagTask)~ m_tasks
  -ParamStore m_params
  -vector~TaskInterceptor~ m_interceptors
  -vector~PeriodicJob*~ m_periodicJobs
  -DagReport m_lastReport
  -function m_reportCallback
  -shared_ptr~RunControl~ m_control
  -unique_ptr~ThreadPool~ m_pool
  +addTask~T~(deps,name,args...) T*
  +createParam~T~(name) T*
  +execute(mode) DagStatus
  +cancel()/yield()/resume()
  +lastReport() DagReport
  +poolStatistics() ThreadPoolStatistics
  +setReportCallback(cb)
  +dump(ostream)
}
class DagScheduler{
  <<static util>>
  +schedule(tasks,ctx,mode)$ DagStatus
}
class RunControl{
  +cancel()
  +yield()
  +resume()
  +checkpoint()
  +cancelled() bool
  +reset()
}
class RunContext{
  +param~T~(name) T*
  +submitAsync~F~(f)
  +submitDetached~F~(f)$
  +withNested() RunContext
  +isNested() bool
  +timed~F~(f)
  +cancelled() bool
}
class TaskInterceptor{
  +function beforeRun
  +function afterRun
}
class ParamStore{
  -unordered_map~string,HolderPtr~ m_entries
  +create~T~(name) T*
  +find~T~(name) T*
}
class RunCounters{
  +atomic started/completed/failed/skipped
  +atomic totalRunUs/maxRunUs
  +accumulate(us,ok)
}
class ThreadPool{
  <<threadpool库>>
  +SubmitJob(key,prio,timeout,f)
  +GetStatistics()
}
class RunNode{
  <<scheduler临时表>>
  +DagTask* task
  +uint32 pendingDeps
  +vector~uint32~ successors
  +bool finished
}
class PendingHolder{
  <<超时收尾>>
  +attach(future)
  +drain(status) DagStatus
}
DagPipeline *-- ThreadPool : unique_ptr独占(最后声明→最先析构)
DagPipeline *-- "0..*" DagTask : unique_ptr独占
DagPipeline *-- ParamStore
DagPipeline *-- "0..*" TaskInterceptor
DagPipeline *-- RunControl : shared_ptr
DagPipeline ..> DagScheduler : execute调用
DagScheduler ..> RunContext : 注入任务
DagScheduler ..> RunNode : schedule期自建
DagScheduler ..> PendingHolder : HoldByPipeline收集
RunContext o-- RunCounters : shared_ptr
RunContext o-- RunControl : shared_ptr
RunContext --> ThreadPool : 引用
RunContext --> ParamStore : 引用
RunControl ..> RunNode : checkpoint影响派发
```

### 11.3 监控与可视化类图

```mermaid
classDiagram
class DagReport{
  +uint64 wallTimeUs/tasksStarted/tasksCompleted
  +uint64 tasksFailed/tasksSkipped
  +uint64 totalRunUs/maxRunUs
  +size_t maxParallelism
  +avgRunUs() uint64
}
class RunCounters{
  <<原子计数>>
  +accumulate(us,ok)
}
class DagAnalyzer{
  <<static util>>
  +analyze(roots,maxPar&,depth)$
}
class DagDump{
  <<static util>>
  +toDot(roots,os,perf?)$
}
class TimingRecorder{
  -shared_ptr~Stats~ m_stats
  +interceptor() TaskInterceptor
  +snapshot() PerfMap
  +reset()
}
class PerfInfo{
  +uint64 totalUs
  +uint64 count
}
class TaskInterceptor{
  <<钩子>>
}
class ThreadPoolStatistics{
  <<threadpool原生>>
  +totalSubmitted/totalCompleted/totalFailed
  +totalCancelled/avg/max耗时
}
RunCounters ..> DagReport : buildReport快照
DagAnalyzer ..> DagReport : maxParallelism输入
TimingRecorder ..> TaskInterceptor : 生成采集钩子
TimingRecorder *-- PerfInfo : PerfMap值
DagDump ..> PerfInfo : label性能标注
DagReport ..> ThreadPoolStatistics : poolStatistics()并列(两级监控)
```

### 11.4 执行主时序（execute，Wave模式）

```mermaid
sequenceDiagram
participant U as 调用方
participant P as DagPipeline
participant S as DagScheduler
participant TP as ThreadPool(threadpool)
participant T as DagTask
participant C as RunControl
U->>P:execute(Wave)
P->>P:counters=新shared_ptr/control.reset()
P->>P:周期任务start()、全根setup()
P->>S:schedule(roots,ctx,Wave)
S->>S:建临时表RunNode[](校验未注册依赖)
loop 每轮直到无就绪
  S->>C:checkpoint()暂停则阻塞
  C-->>S:cancelled→drain后fail(-2)返回
  S->>TP:SubmitJob(就绪任务,executeTask包装)
  TP->>T:executeTask:beforeRun→run(ctx)→afterRun
  T-->>TP:DagStatus
  TP-->>S:整轮future收齐
  S->>S:失败→drain返回/成功→pendingDeps--
end
S-->>P:DagStatus(全部完成|cycle detected)
P->>P:全根teardown()/周期任务stop()
P->>P:buildReport(计数快照+DagAnalyzer)
P->>P:LOGI摘要+reportCallback
P-->>U:DagStatus
```

### 11.5 超时决策时序（applyTimeout分流）

```mermaid
sequenceDiagram
participant S as 调度线程(DagScheduler)
participant TP as ThreadPool
participant W as 任务线程
participant H as PendingHolder
S->>TP:SubmitJob(超时任务executeTask)
S->>S:future.wait_for(timeoutMs)
alt 按时结束
  TP-->>S:ready
  S->>S:node.finished=true,返回真实结果
else 超时
  alt AsError
    S->>S:skipped+=未派发后继,node.finished=true
    S-->>S:fail("timed out")→中止后续调度
  else HoldByPipeline
    S->>H:attach(future)收集
    S-->>S:视同成功,继续调度下游
  else NoHold
    S-->>S:丢弃future直接放行
  end
  Note over TP,W:执行体继续后台运行,结束时由executeTask计入completed/failed
end
Note over S,H:schedule末尾:holder.drain(finalStatus)统一等待HoldByPipeline收尾
```

### 11.6 取消/暂停跨线程时序

```mermaid
sequenceDiagram
participant M as 主线程(调度循环)
participant R as RunControl
participant X as 控制线程
participant W as 在途任务
M->>R:checkpoint()（轮间检查点）
R-->>M:无请求，继续
M->>W:SubmitJob批量派发（本轮N个）
X->>R:yield()
Note over X,R:m_yielding=true（不影响执行中任务）
M->>M:本轮收齐→下一轮扫描就绪
M->>R:checkpoint()
R-->>M:阻塞等待resume/cancel
X->>R:resume()
R-->>M:唤醒,继续派发
X->>R:cancel()
Note over R:m_cancelled=true,m_yielding=false,notify_all
M->>M:本轮收齐→检查点放行→判定cancelled
M->>M:skipped+=剩余;holder.drain(finalStatus)
M-->>M:return DagStatus::fail("dag cancelled",-2)
Note over W:已派发的在途任务自然收尾,统计完整(引用均为ctx值拷贝,安全)
```

### 11.7 Dynamic模式就绪即派发时序

```mermaid
sequenceDiagram
participant P as 主线程(DagPipeline)
participant ST as Shared(堆化状态)
participant TP as ThreadPool/任务线程(完成回调)
participant RC as RunControl
P->>ST:nodes移入shared_ptr<Shared>(堆化)，登记入口任务/inflight
P->>RC:checkpoint()（入口提交前，只拦yield不拦cancel）
P->>TP:SubmitJob(入口任务,完成回调)
loop 每个任务完成回调
  TP->>ST:锁内inflight--、状态收敛/判定取消失败，收集就绪后继
  Note over TP,RC:completed++由executeTask→timed→RunCounters::accumulate在任务结束时累计(非锁内)
  alt 取消或失败
    ST->>ST:finalStatus首个胜出，aborted=true
    ST->>ST:剩余节点计入skipped
  else 正常
    TP->>ST:后继pendingDeps--,收集readyNext
  end
  TP->>RC:checkpoint()（后继派发前，只拦yield不拦cancel）
  TP->>ST:锁外调用(*submit)(readyNext)派发至ThreadPool
  TP->>ST:cv.notify
end
P->>ST:cv.wait(inflight==0||aborted)
Note over TP,RC:取消在提交路径上置位时本轮任务仍会提交，随后由回调收敛为aborted
Note over P,ST:取消可提前放行——回调持shared状态/holder,栈安全
P->>P:holder.drain(finalStatus)→返回（取消为-2）
```

---

## 附：与其它文档的关系

- `doc/PACKAGING.md`——打包部署（一层目录+单一include根+`Tp::*`导出目标）
- `../README.md`——工程总览与权威目录树（四层职责、角色目录判据）
- `doc/BASE-DESIGN.md`——base基础设施层（本框架所用日志、线程安全容器与原`contrib`通用件的归属地）
- `doc/TP-DESIGN.md`——threadpool设计书（本框架的执行引擎，接口/实现分离范式来源）
- `dagflow/README.md`——模块入口简介
