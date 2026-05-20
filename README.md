# ORCP_2

开放实时计算平台（Open Realtime Compute Platform）——基于 Spring Cloud +
Kafka + Flink SQL + OceanBase MySQL 模式构建的最小可生产实时计算系统。

完整项目位于 [`realtime-compute-platform/`](realtime-compute-platform/) 目录下，
请从那里开始：

- [`realtime-compute-platform/README.md`](realtime-compute-platform/README.md)
  ——模块说明、构建与运行步骤
- [`realtime-compute-platform/AGENTS.md`](realtime-compute-platform/AGENTS.md)
  ——给 AI / 人类协作者的硬性约束
- [`ORCP_IMPLEMENTATION.md`](ORCP_IMPLEMENTATION.md)
  ——完整实施规范

## 快速构建

```bash
cd realtime-compute-platform
mvn clean package -DskipTests
```
