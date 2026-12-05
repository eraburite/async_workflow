# dagflow 模块

`Tp::dagflow` 是异步工具包的 DAG 计算调度层，以 `threadpool` 为执行引擎；三方通常只 include 门面头 `dagflow/DagFlow.h`。

主要能力：图构建、Wave/Dynamic 双模式调度、组构件（组/单选/谓词/多数/栅栏）、元素级超时、运行控制、拦截器与 DOT 可视化。

## 延伸阅读

- [DF-DESIGN.md](../doc/DF-DESIGN.md)：dagflow 设计文档
- [TESTS.md](../doc/TESTS.md)：测试用例逐条说明
- [README.md](../README.md)：工程总览与权威目录树
