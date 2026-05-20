# 数据流图（Data Flow）

> 面向：架构师、产品负责人、对账 / 运维人员。
> 目标：描述数据在系统内的形态变化、关键字段、对账锚点。

## 1. 端到端总览

```mermaid
flowchart LR
    BizDB[(上游业务库)]
    CDCApp[CDC 采集器<br/>不在本项目范围]
    Kafka[(Kafka<br/>ods.*)]
    Ingest[ingestion-service]
    ODS[(ods_*)]
    Flink[Flink SQL 作业]
    ADS[(ads_*)]
    BI[BI / 业务查询]

    BizDB --> CDCApp --> Kafka
    Kafka --> Ingest --> ODS
    Kafka --> Flink --> ADS
    ADS --> BI
    ODS -. 对账 / 补数 .-> BI

    classDef ext fill:#fde68a,stroke:#b45309
    classDef store fill:#e0f2fe,stroke:#0284c7
    class BizDB,CDCApp ext
    class Kafka,ODS,ADS store
```

边界：

- 上游 CDC 采集器（Debezium / Maxwell / 自研）**不在本项目范围**，本系统的契约仅是 Kafka 上的 JSON 信封。
- ODS / ADS 都在同一套 OceanBase，物理隔离靠表前缀。

## 2. 标准 CDC 消息格式

所有 `ods.*` topic 上的消息使用同一个 JSON 信封：

```json
{
  "table": "order_info",
  "op": "u",
  "ts_ms": 1715900000000,
  "pk": { "order_id": "O10001" },
  "before": { "order_id": "O10001", "amount": 98.00, "status": "NEW" },
  "after":  { "order_id": "O10001", "user_id": "U001", "amount": 128.50,
              "status": "PAYED", "city": "上海",
              "event_time": "2026-05-17 10:20:00",
              "update_time": "2026-05-17 10:20:00" }
}
```

| 字段 | 含义 | 备注 |
|------|------|------|
| `table` | 业务表名（不含 `ods_` 前缀） | 路由依据 |
| `op` | `c` 新增 / `u` 更新 / `d` 删除 / `r` 快照 | 见 `OpType` 枚举 |
| `ts_ms` | 上游事件发生时间，毫秒 | 可用于事件时间 |
| `pk` | 主键键值对 | delete 消息缺 after 时也能拿到主键 |
| `before` | 变更前镜像 | 删除场景常用 |
| `after` | 变更后镜像 | upsert 主路径 |

## 3. ODS 链路：消息到行

```mermaid
sequenceDiagram
    participant K as Kafka topic<br/>ods.order_info
    participant C as CdcDispatcherConsumer
    participant R as TopicConfigRegistry
    participant S as OrderUpsertService
    participant DB as ods_order_info
    participant DLQ as realtime_dead_letter

    K->>C: ConsumerRecord(value=CDC JSON)
    C->>R: isTopicEnabled(topic)?
    alt 未启用
        R-->>C: false
        C->>K: ack（直接跳过）
    else 已启用
        R-->>C: true
        C->>C: 反序列化为 CdcMessage
        C->>R: findByCdcTable(msg.table)?
        alt 元数据不存在
            R-->>C: null
            C->>DLQ: 入死信（IllegalArgumentException）
            C->>K: ack
        else 找到映射
            C->>S: apply(msg, record)
            alt op = c/u/r
                S->>DB: INSERT … ON DUPLICATE KEY UPDATE
            else op = d
                S->>DB: UPDATE … SET is_deleted = 1
            end
            S-->>C: 成功
            C->>K: ack
        end
    end
```

每条 ODS 行附带的元数据列：

| 列 | 用途 |
|----|------|
| `kafka_topic` | 来源 topic |
| `kafka_partition` | 分区号 |
| `kafka_offset` | 消费的 offset，对账 / 重放锚点 |
| `sync_time` | 落库时间，监控延迟 |
| `is_deleted` | 逻辑删除标识 |

## 4. ADS 链路：流到指标

```mermaid
sequenceDiagram
    participant K1 as ods.order_info
    participant K2 as ods.user_info
    participant FS as Flink Source<br/>kafka_order_info / kafka_user_info
    participant J as LEFT JOIN<br/>on user_id
    participant W as TUMBLE 1 min
    participant Sink as JDBC Sink<br/>ads_order_city_minute
    participant DB as OceanBase

    K1->>FS: 订单流（带 watermark）
    K2->>FS: 用户流
    FS->>J: 行级关联
    J->>W: 关联结果
    W->>W: 按 (city, 1min) 累计
    W->>Sink: 窗口结束输出
    Sink->>DB: INSERT ON DUPLICATE KEY UPDATE
```

时间语义：

- **事件时间**：`o.event_time`，watermark 容忍由 `${order.watermark.delay}` 决定（默认 10 秒）。
- **窗口**：1 分钟滚动窗口。
- **触发**：watermark 越过窗口右边界时输出，结果按 `(stat_minute, city)` 主键写入。

## 5. 字段映射对照

### 5.1 订单：Kafka → ODS

| Kafka `after` 字段 | `ods_order_info` 列 |
|--------------------|---------------------|
| `order_id` | `order_id`（主键） |
| `user_id` | `user_id` |
| `amount` | `amount` |
| `status` | `status` |
| `city` | `city` |
| `event_time` | `event_time` |
| `update_time` | `update_time` |
| 不在消息中 | `is_deleted = 0`（upsert 时）/ `1`（delete 时） |
| 来自 ConsumerRecord | `kafka_topic / kafka_partition / kafka_offset` |
| `NOW()` | `sync_time` |

### 5.2 订单聚合：ODS → ADS

| 来源 | 计算逻辑 | `ads_order_city_minute` 列 |
|------|----------|----------------------------|
| `TUMBLE_START(o.event_time, INTERVAL '1' MINUTE)` | 1 分钟窗口起点 | `stat_minute`（主键 1） |
| `COALESCE(u.city, o.city)` | 用户维表优先，回退订单 city | `city`（主键 2） |
| `COUNT(*)` | 当窗口订单总数 | `order_count` |
| `SUM(CASE WHEN status='PAYED' THEN 1 ELSE 0)` | 支付订单数 | `pay_order_count` |
| `SUM(CASE WHEN status='PAYED' THEN amount ELSE 0)` | 支付金额 | `pay_amount` |
| `CURRENT_TIMESTAMP` | 写入时间，便于排查 | `update_time` |

## 6. 失败 / 重放数据流

```mermaid
flowchart LR
    Bad[消息处理失败]
    DLQ[(realtime_dead_letter<br/>topic / partition / offset / body / error)]
    Op[运维查询 + 修数据]
    RT[(realtime_replay_task<br/>topic / range / status / attempts)]
    Worker[ReplayWorker<br/>定时调度抢占]
    Kafka[(Kafka offset)]

    Bad --> DLQ
    DLQ --> Op
    Op -->|POST /api/ingestion/replay-tasks| RT
    RT --> Worker
    Worker -->|claim NEW→RUNNING| RT
    Worker -->|按 [start, end] 拉取| Kafka
    Worker --> Bad
    Worker -->|完成回写 status=DONE/FAILED| RT
    Worker -->|区间内死信置 PROCESSED| DLQ

    classDef store fill:#e0f2fe,stroke:#0284c7
    class DLQ,RT,Kafka store
```

`ReplayWorker` 默认每 30 秒一次，按 `attempts < max-attempts` 抢占 NEW 任务，
用独立 KafkaConsumer 在 `[startOffset, endOffset]` 范围内拉取消息，逐条交给主链路
共享的 `CdcDispatchService.dispatch()` 处理；执行失败的任务保持 FAILED，
通过 `POST /api/ingestion/replay-tasks/{id}/reset` 可重置回 NEW 续跑。

## 7. 对账锚点与对账数据流

| 对账场景 | 锚点 | 落表 | 触发方式 |
|----------|------|------|----------|
| 上游 vs ODS | Kafka `(end-offset - begin-offset)` 求和 vs ODS 表区间内 `COUNT(1)` | `realtime_reconciliation_result.recon_type='ODS_VS_UPSTREAM'` | `ReconciliationWorker` 每 5 分钟 / `GET /api/admin/reconciliation/ods` |
| ADS vs ODS | ADS 表行数 / 金额 vs 在 ODS 端按相同口径再聚合 | `realtime_reconciliation_result.recon_type='ADS_VS_ODS'` | `ReconciliationWorker` 每 5 分钟 / `GET /api/admin/reconciliation/ads` |
| 是否有数据丢失 | `realtime_dead_letter.status='NEW'` 是否还有未处理记录 | 直接查死信表 | 告警 |

```mermaid
flowchart LR
    KafkaAdmin[(Kafka AdminClient<br/>list-offsets)]
    ODS[(ods_*)]
    ADS[(ads_*)]
    Worker[ReconciliationWorker<br/>fixed-delay 5min]
    Result[(realtime_reconciliation_result)]

    Worker -->|每分区 begin/end| KafkaAdmin
    Worker -->|窗口内 COUNT 与 max(offset)| ODS
    Worker -->|按口径再聚合| ODS
    Worker -->|读 ADS 同窗口| ADS
    Worker -->|结果落库 + passed 标记| Result

    classDef store fill:#e0f2fe,stroke:#0284c7
    class ODS,ADS,Result,KafkaAdmin store
```

差异判断阈值由 `realtime.reconciliation.ods.count-threshold` /
`realtime.reconciliation.ads.count-threshold` /
`realtime.reconciliation.ads.amount-threshold` 控制，超过阈值时
`passed=0`，配合监控可直接告警。

## 8. 数据保留策略（建议）

实际策略由业务 / 合规决定，下面是常用基线：

| 表 | 建议保留 | 原因 |
|----|----------|------|
| `ods_*` | 与上游一致或更长 | 用于补数和回看 |
| `ads_*` | 12 ~ 24 个月 | 业务报表常用周期 |
| `realtime_dead_letter` | 已处理：30 天；未处理：永久 | 审计 + 排查 |
| `realtime_replay_task` | 90 天 | 操作审计 |

清理可以用每日定时任务 `DELETE` 或分区表方式实现，不在第一版代码内置。
