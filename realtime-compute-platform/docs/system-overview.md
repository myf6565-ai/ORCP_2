# 系统说明（System Overview）

> 面向：项目经理、架构师、产品负责人。
> 目标：在 5 分钟内理解系统做什么、由什么组成、关键风险在哪。

## 1. 项目定位

ORCP（Open Realtime Compute Platform）是一套**最小可生产**的实时计算骨架：把上游业务系统发布到 Kafka 的表级变更（CDC）实时同步到 OceanBase ODS 层，再用 Flink SQL 做多表关联与窗口聚合，把指标结果写入 ADS 层供查询。

关键词：**最小可生产**、**配置化**、**可扩展**、**可排查**。

不在范围内的内容（避免误判预期）：

- 不是完整的实时数仓平台，没有数据建模工具、血缘、SQL 在线编辑。
- 不是 BI / 可视化系统，仅产出结构化结果表。
- 第一版不追求端到端 Exactly Once，目标是「至少一次 + 主键幂等」。

## 2. 业务价值

| 价值点 | 说明 |
|--------|------|
| 业务镜像 | 把分布在不同系统的业务表实时聚合到一个 ODS 库，统一查询和补数 |
| 实时指标 | 通过 Flink SQL 产出秒/分钟级指标，替代 T+1 批跑 |
| 故障可追 | Kafka offset、死信表、重放任务串起完整问题闭环 |
| 扩展低成本 | 加一张 ODS 表约 20 分钟、加一个 ADS 场景约 15 分钟，无需新增模块 |

## 3. 系统组成

四个 Maven 模块 + 一个部署目录：

| 模块 | 角色 | 关键技术 |
|------|------|----------|
| `realtime-common` | 公共模型、JSON 工具、统一异常处理基类 | Jackson |
| `realtime-ingestion-service` | Kafka → OceanBase ODS：分发消费、ODS 写入、死信、自动重放、配置中心 | Spring Boot 2.7.18、Spring Kafka、JdbcTemplate、MyBatis |
| `realtime-admin-service` | 管理后台：topic / job 元数据、统一作业管理（启停 Flink）、对账 worker | Spring Boot 2.7.18、MyBatis、RestTemplate、Kafka AdminClient |
| `realtime-flink-jobs` | Flink SQL 实时计算：多表 Join + 1 分钟窗口聚合 | Flink 1.19.3、Flink SQL、JDBC sink、Kafka source |
| `realtime-deploy` | SQL 初始化脚本、Flink 配置、启动脚本、docker-compose | Shell、Docker Compose |

### 3.1 角色划分

```
┌────────────────────────────────────────────────────────────┐
│                      上游业务系统                          │
└────────────────────────┬───────────────────────────────────┘
                         │ 标准 CDC JSON
                         ▼
                ┌────────────────┐
                │     Kafka      │ 唯一上游契约
                └────────┬───────┘
                         │
       ┌─────────────────┴────────────────┐
       │                                  │
       ▼                                  ▼
┌──────────────────────┐        ┌──────────────────────┐
│ ingestion-service    │        │ Flink SQL Job        │
│ (Spring Boot)        │        │ (Flink 集群)         │
│ - 解析 + 路由        │        │ - 多表 JOIN          │
│ - upsert ODS         │        │ - 1 分钟窗口聚合     │
│ - 死信 / 重放        │        │ - JDBC upsert ADS    │
└──────────┬───────────┘        └──────────┬───────────┘
           │                               │
           ▼                               ▼
┌──────────────────────────────────────────────────────────┐
│                  OceanBase（MySQL 模式）                 │
│  ods_*（业务镜像） │ ads_*（指标结果） │ realtime_*（元数据） │
└──────────────────────────────────────────────────────────┘
                ▲
                │ 元数据 / 启停作业 / 对账
                │
        ┌───────┴───────────────────────┐
        │ admin-service                 │
        │ (Spring Boot)                 │
        │  ┌─────────────────────────┐  │
        │  │ FlinkJobController      │──┼──> Flink REST :8081
        │  │ ReconciliationController│  │
        │  │ ReconciliationWorker    │  │
        │  │ KafkaOffsetService      │──┼──> Kafka AdminClient
        │  └─────────────────────────┘  │
        └───────────────────────────────┘
```

## 4. 两条核心链路

### 4.1 ODS 同步链路（Kafka → ingestion-service → OceanBase ODS）

- **目的**：把上游业务表实时镜像到本地 ODS。
- **入口**：`ods.*` 系列 Kafka topic，统一的 CDC JSON 信封（`table / op / pk / before / after`）。
- **行为**：分发型消费者按 `msg.table` 路由到对应 `AbstractOdsUpsertService` 子类，
  通过 `INSERT … ON DUPLICATE KEY UPDATE` 做主键幂等写入。
- **可靠性**：手动 ack + 容器级 `DefaultErrorHandler`，处理失败的消息进入
  `realtime_dead_letter` 表；topic 启停由 `realtime_topic_config` 控制。

### 4.2 ADS 计算链路（Kafka → Flink SQL → OceanBase ADS）

- **目的**：实时多表关联 + 窗口聚合，产出业务指标。
- **入口**：同一份 Kafka topic（多消费组隔离）。
- **行为**：Flink SQL 定义 source/sink 表 + INSERT 语句，按场景目录组织
  （如 `sql/order_city_minute/`），通过 `${...}` 占位符外部化连接信息。
- **可靠性**：开启 checkpoint（默认 60 秒），JDBC sink 设置主键 upsert，
  RETAIN_ON_CANCELLATION 让运维能从最近一次 checkpoint 恢复。

### 4.3 自愈、统一管理与对账（admin-service 提供）

- **死信自动重放**：ingestion-service 内置 `ReplayWorker`，定时（默认 30 秒）
  抢占 `realtime_replay_task` 中的 NEW 任务，按 `(topic, partition, [start, end])`
  独立 KafkaConsumer 拉取并通过共享的 `CdcDispatchService` 重放，
  完成后将区间内死信记录置 PROCESSED；失败次数超阈值后保持 FAILED 等待人工 reset。
- **统一作业管理**：admin-service 把 `realtime_job_config` 元数据与 Flink REST API
  绑定起来，提供 `start / stop / cancel / runtime` 端点，运维不必登录 Flink 集群即可
  启停多场景作业；start 会自动上传 jar、提交并写回 `last_job_id`。
- **关键指标对账**：admin-service 内置 `ReconciliationWorker`，每 5 分钟跑一次：
  - **ODS vs 上游**：用 Kafka AdminClient 拉 begin/end offset，与 ODS 区间内行数比对；
  - **ADS vs ODS**：把 ADS 的关键指标在 ODS 端按相同口径再聚合一次比对；
  结果写入 `realtime_reconciliation_result`，供监控告警与人工排查使用。

## 5. 容量与性能参考

下面是单机部署的经验值，供前期规划参考，**生产请按实测值校准**。

| 维度 | 参考值 | 说明 |
|------|--------|------|
| ingestion-service 单实例吞吐 | 3,000–10,000 msg/s | 取决于 OceanBase 写入延迟，可水平扩容（`spring.kafka.listener.concurrency`） |
| ingestion-service JVM | 2 GB / 2 核 | Hikari 池 20 连接，`max-poll-records=500` |
| Flink TaskManager | 2 GB / 2 slot 起步 | 单作业并行度 2，按 source 分区数水平扩容 |
| Checkpoint 大小 | 几 MB ~ 几十 MB | 仅含算子 state，本身不持久化历史数据 |
| OceanBase 连接 | 业务库 30–50 连接足够 | ingestion 服务实例 × `maximum-pool-size` 不要超过 OB 上限 |
| 端到端延迟 | 秒级到分钟级 | 取决于 Kafka 延迟、watermark 容忍、checkpoint 间隔 |

## 6. 角色与权限

| 角色 | 主要操作 | 推荐账号 |
|------|----------|----------|
| 业务方 | 仅查询 ADS 结果表 | OB 只读账号 `realtime_reader` |
| 应用 | 读写 ODS / ADS / 元数据 | OB 业务账号 `realtime_user` |
| DBA / 部署 | DDL、初始化、扩列 | OB 高权账号（一次性使用） |
| 运维 / SRE | 重启服务、查死信、提交重放任务、Flink 集群运维 | 服务器登录 + admin 接口 |
| 开发 | 改代码、加表、加场景 | 开发分支 + 评审流程 |

## 7. 关键风险与缓解

| 风险 | 影响 | 缓解措施 |
|------|------|----------|
| OceanBase 抖动或不可用 | ODS / ADS 写入失败堆积 | ODS 失败入死信、Flink 失败靠 checkpoint 恢复；监控写入延迟，配主备库切换预案 |
| Kafka 数据格式变更 | 解析失败、消息进死信 | 上游与本系统通过统一 CDC 契约对接；增加字段不破坏；删除字段需走变更评审 |
| 单条脏数据阻塞分区 | 默认行为是写死信 + ack 跳过 | 已固化为容器级错误处理器；脏数据通过 admin 死信接口排查 |
| Flink 作业挂掉 | ADS 指标停止更新 | RETAIN_ON_CANCELLATION + 固定延迟重启策略；监控 Flink 作业 RUNNING 状态 |
| 元数据被误改（topic_config） | 全量同步停止 | DBA 限制 update 权限；变更走脚本上线 |
| 生产配置误用本地默认值 | 连到错误的库 / Kafka | prod profile 已要求 `${DB_URL}` 必须注入，缺失则启动失败 |

## 8. 上线 / 演进路线

第一版（当前）：

- 两条链路打通，最小可运行。
- ODS / ADS 各一张样表，作为模板。

近期规划（按需启动）：

1. ODS 表元数据驱动 SQL（去掉每张表的 Service 子类）。
2. 死信自动重放 worker（目前是手动创建任务）。
3. 多场景 Flink 作业并行运行 + 统一作业管理 UI。
4. 关键指标对账（ODS 与上游、ADS 与 ODS）。

不在近期规划：

- 在线 SQL 编辑发布平台、可视化建模、血缘图谱、严格端到端 Exactly Once。
