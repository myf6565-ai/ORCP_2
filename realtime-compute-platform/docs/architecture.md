# 逻辑架构图

> 面向：架构师、技术评审、新人快速建立心智模型。
> 所有图都用 Mermaid，GitHub / Kiro / VS Code 预览即可渲染。

## 1. 部署视图

展示进程级别的拓扑，谁部署在哪、谁连谁。

```mermaid
flowchart LR
    subgraph Upstream["上游业务系统"]
        APP1[业务系统 A]
        APP2[业务系统 B]
    end

    subgraph KafkaCluster["Kafka 集群"]
        T1[(ods.order_info)]
        T2[(ods.user_info)]
    end

    subgraph Ingestion["ingestion-service<br/>Spring Boot 进程"]
        Disp[CdcDispatcherConsumer]
        UpsertO[OrderUpsertService]
        UpsertU[UserUpsertService]
        DLQ[DeadLetterService]
        Reg[TopicConfigRegistry]
    end

    subgraph FlinkCluster["Flink 集群"]
        JM[JobManager]
        TM1[TaskManager-1]
        TM2[TaskManager-2]
    end

    subgraph Admin["admin-service<br/>Spring Boot 进程"]
        Topic[TopicConfig API]
        Job[JobConfig API]
        Flink[FlinkJob API]
    end

    subgraph OB["OceanBase（MySQL 模式）"]
        ODS[(ods_*)]
        ADS[(ads_*)]
        META[(realtime_topic_config<br/>realtime_job_config<br/>realtime_dead_letter<br/>realtime_replay_task)]
    end

    APP1 -->|发布 CDC| T1
    APP2 -->|发布 CDC| T2

    T1 --> Disp
    T2 --> Disp
    Disp --> UpsertO
    Disp --> UpsertU
    Disp -. 启停 .-> Reg
    Reg <-->|定时刷新| META
    UpsertO --> ODS
    UpsertU --> ODS
    Disp -. 失败 .-> DLQ
    DLQ --> META

    T1 --> JM
    T2 --> JM
    JM --> TM1
    JM --> TM2
    TM1 --> ADS
    TM2 --> ADS

    Topic --> META
    Job --> META
    Flink -.HTTP.-> JM

    classDef store fill:#e8f4ff,stroke:#3b82f6
    classDef proc fill:#f1f5f9,stroke:#64748b
    class ODS,ADS,META,T1,T2 store
```

要点：

- 一份 Kafka topic 同时被 ingestion-service 与 Flink 消费（不同消费组）。
- ingestion-service 与 admin-service 都连同一个 OceanBase 库，但走不同表。
- admin-service 通过 HTTP 转发查询 Flink REST API，**不直接操作 Flink 集群**。

## 2. 模块依赖视图

展示 Maven 模块之间的依赖关系。

```mermaid
flowchart TD
    Common[realtime-common<br/>模型 / 工具 / 异常]
    Ingestion[realtime-ingestion-service]
    Admin[realtime-admin-service]
    Flink[realtime-flink-jobs]

    Ingestion --> Common
    Admin --> Common
    Flink --> Common

    classDef lib fill:#fef3c7,stroke:#d97706
    classDef app fill:#dbeafe,stroke:#2563eb
    class Common lib
    class Ingestion,Admin,Flink app
```

约束：

- **三个上层模块互不依赖**，所有共享类型只能放 common。
- common 不依赖 Spring runtime（spring-web 是 `provided`），保持 Flink 模块也能复用。

## 3. ingestion-service 内部分层

```mermaid
flowchart TD
    K[Kafka Listener<br/>容器级 DefaultErrorHandler]
    C[CdcDispatcherConsumer]
    R[TopicConfigRegistry<br/>定时刷新缓存]
    A[AbstractOdsUpsertService]
    O[OrderUpsertService]
    U[UserUpsertService]
    DS[CdcDispatchService<br/>共享路由 + 落库]
    DLQ[DeadLetterRepository<br/>JdbcTemplate 写入]
    M[(realtime_dead_letter)]
    OB[(ods_*)]
    RW[ReplayWorker<br/>定时调度]
    RT[(realtime_replay_task)]

    K --> C
    C -->|isTopicEnabled<br/>findByCdcTable| R
    C --> DS
    DS -->|按 msg.table 路由| A
    A <|-- O
    A <|-- U
    O --> OB
    U --> OB
    C -. 异常抛出 .-> K
    K -. recoverer .-> DLQ
    DLQ --> M

    RW -->|claim NEW→RUNNING| RT
    RW -->|按 [start,end] 拉取| C
    RW --> DS
    RW -->|markProcessedByRange| DLQ

    classDef store fill:#e8f4ff,stroke:#3b82f6
    class M,OB,RT store
```

要点：

- 消费者本身**不写 try/catch**，异常走容器级错误处理器。
- 所有写 ODS 的子类共用一个抽象基类，op 分发逻辑只维护一处。
- 主链路与重放链路共享 `CdcDispatchService`，避免双份逻辑。
- topic 启停校验通过内存注册表 + 数据库元数据（默认 60 秒刷新）。
- `ReplayWorker` 用独立 KafkaConsumer 拉取，不影响主消费组 offset。

## 4. Flink SQL 作业内部

```mermaid
flowchart LR
    subgraph SourceA["source_*.sql"]
        SO[kafka_order_info<br/>WATERMARK]
        SU[kafka_user_info]
    end

    subgraph Pipeline["insert_*.sql"]
        J[LEFT JOIN<br/>by user_id]
        W[TUMBLE 1 minute<br/>group by city]
        AGG[聚合：count / sum]
    end

    subgraph SinkA["sink_*.sql"]
        SK[ads_order_city_minute<br/>PRIMARY KEY upsert]
    end

    SO --> J
    SU --> J
    J --> W --> AGG --> SK

    classDef topic fill:#fef3c7,stroke:#d97706
    classDef sink fill:#dcfce7,stroke:#16a34a
    class SO,SU topic
    class SK sink
```

要点：

- SQL 文件按字典序执行：`source_* < sink_* < insert_*`，靠命名保证依赖顺序。
- watermark 容忍由 `${order.watermark.delay}` 占位符注入，不同环境可调。

## 5. 配置外部化

展示同一个 jar 在不同环境如何切换连接信息。

```mermaid
flowchart LR
    JAR[realtime-flink-jobs.jar]
    CLI[--key value<br/>命令行参数]
    Defaults[job.properties<br/>jar 内默认值]
    PT[ParameterTool<br/>合并]
    SQL[SQL 文件<br/>$&#123;...&#125; 占位符]
    Out[最终生效 SQL]

    CLI --> PT
    Defaults --> PT
    JAR --> Defaults
    JAR --> SQL
    PT --> Out
    SQL --> Out
```

约定：命令行 > `job.properties`，未提供的占位符直接抛错而不是静默替换为空字符串。

## 6. 失败处理流

```mermaid
flowchart LR
    M[Kafka 消息]
    P[反序列化]
    R[路由 / 落库]
    OK[ack 提交 offset]
    EH[DefaultErrorHandler]
    DL[realtime_dead_letter]
    Op[运维查询 / 补数]
    RT[realtime_replay_task]
    RW[ReplayWorker]

    M --> P --> R
    R -->|成功| OK
    R -->|异常| EH
    P -->|异常| EH
    EH -->|可重试| R
    EH -->|重试用尽| DL
    EH --> OK
    DL --> Op
    Op -->|POST /replay-tasks 或自动| RT
    RT --> RW
    RW -->|拉取并 dispatch| R
    RW -->|区间内死信置 PROCESSED| DL
```

策略：

- 反序列化错误（`IllegalArgumentException`）不参与重试，直接进死信。
- 重试次数由 `realtime.consumer.retry.attempts` 控制（默认 0）。
- 死信落库后 ack 提交 offset，避免脏数据阻塞分区。
- `ReplayWorker` 默认每 30 秒一次抢占 NEW 任务并完整重放，处理过的死信记录自动置 PROCESSED。

## 7. 对账组件

```mermaid
flowchart TD
    Worker[ReconciliationWorker<br/>fixed-delay 5min]
    Svc[ReconciliationService]
    KAdmin[Kafka AdminClient]
    OdsTbls[(ods_*)]
    AdsTbls[(ads_*)]
    Result[(realtime_reconciliation_result)]
    API[ReconciliationController<br/>/api/admin/reconciliation/*]

    Worker --> Svc
    API --> Svc
    Svc -->|begin/end offset 求和| KAdmin
    Svc -->|窗口内 COUNT / 重聚合| OdsTbls
    Svc -->|读 ADS 同窗口| AdsTbls
    Svc -->|按阈值判定 passed| Result

    classDef store fill:#e8f4ff,stroke:#3b82f6
    class OdsTbls,AdsTbls,Result store
```

要点：

- `ReconciliationWorker` 与 admin REST 接口共享 `ReconciliationService`，确保
  「自动对账」与「人工触发对账」走同一套 SQL 和阈值。
- `KafkaOffsetService` 用独立 `AdminClient`，不参与消费链路，仅查 begin/end offset。
- 阈值通过配置覆盖（`realtime.reconciliation.*.threshold`），便于不同环境调整。

## 8. admin 统一作业管理

```mermaid
flowchart LR
    JC[(realtime_job_config)]
    API[FlinkJobController]
    Svc[JobConfigService]
    Cli[FlinkJobService<br/>RestTemplate + HttpClient]
    Flink[(Flink REST<br/>:8081)]

    API --> Svc
    Svc -->|findByName / updateRuntimeInfo| JC
    Svc --> Cli
    Cli -->|/jars/upload| Flink
    Cli -->|/jars/{id}/run| Flink
    Cli -->|/jobs/{jid}/stop| Flink
    Cli -->|PATCH /jobs/{jid}?mode=cancel| Flink
    Cli -->|/jobs/overview| Flink

    classDef store fill:#e8f4ff,stroke:#3b82f6
    class JC,Flink store
```

要点：

- 元数据 `realtime_job_config` 是「我注册了哪些作业」的唯一真实源，UI 直接展示。
- `FlinkJobService` 显式使用 Apache HttpClient request factory 以支持 PATCH。
- start 一次会重新上传 jar（`flink_jar_id` 仅作记录），保证版本对齐。
- stop 触发 savepoint 是异步，admin 立即清空 `last_job_id`，最终状态以
  `/api/admin/flink/jobs/runtime` 视图为准。
