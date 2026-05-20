# 运维手册（Operations Manual）

> 面向：日常值守、SRE、运维管理员。
> 目标：日常巡检、容量、备份、变更、应急有据可依。
>
> 与 [部署手册](deployment-guide.md) 配套使用：部署手册讲「装出来」，本手册讲「日常跑」。
> Flink 集群相关运维操作集中在 [第 6 节](#6-flink-集群运维)。

## 1. 角色与权限

| 角色 | 能做什么 | 不能做什么 |
|------|----------|------------|
| 一线值班 | 看监控、查死信、重启服务、提交重放任务、重启 Flink TM | 改代码、改 SQL、改连接字符串、动 JM HA |
| 二线 SRE | 调整 Hikari / Kafka 并发、Flink 并行度、扩缩 TM、提交 / 升级作业 | 改业务字段语义、改 OB 表结构 |
| DBA | OceanBase DDL、备份恢复、慢 SQL 治理 | 业务库直接 update |
| 开发 | 改代码 / 改 SQL → 走变更上线 | 直接登录生产改文件 |

## 2. 日常巡检

### 2.1 健康检查（每 5 分钟）

```bash
curl -fsS http://<host>:18081/actuator/health   # ingestion-service，必须 status:UP
curl -fsS http://<host>:18080/actuator/health   # admin-service
curl -fsS http://<jm-host>:8081/overview        # Flink 集群存活，taskmanagers 数量
```

建议接入 Prometheus（已开启 `actuator/prometheus`），Flink 监控见 [第 6 节](#6-flink-集群运维)。

### 2.2 Kafka 消费滞后

```bash
kafka-consumer-groups.sh --bootstrap-server <bootstrap> \
  --describe --group realtime-ingestion-group
```

LAG 阈值建议：

| LAG | 处置 |
|-----|------|
| < 1000 | 正常 |
| 1000 ~ 10000 | 短暂尖刺可观察，持续 5 分钟以上需告警 |
| ≥ 10000 | 立即排查，考虑扩容 |

### 2.3 死信表巡检（每天 / 自动告警）

```sql
SELECT topic, error_type, COUNT(*) AS cnt, MIN(create_time) AS first
FROM realtime_dead_letter
WHERE status = 'NEW'
GROUP BY topic, error_type
ORDER BY cnt DESC;
```

任何 `status='NEW'` 数量增长都应触发告警。

### 2.4 Flink 作业状态

详见 [§6.3 集群与作业巡检](#63-集群与作业巡检)。

### 2.5 OceanBase 写入延迟

```sql
SELECT
    table_name,
    MAX(sync_time) AS last_sync,
    TIMESTAMPDIFF(SECOND, MAX(sync_time), NOW()) AS lag_sec
FROM (
    SELECT 'ods_order_info' AS table_name, sync_time FROM ods_order_info
    UNION ALL
    SELECT 'ods_user_info',  sync_time FROM ods_user_info
) t
GROUP BY table_name;
```

`lag_sec > 60` 在低峰期就要怀疑同步停滞。

## 3. 监控指标建议

### 3.1 ingestion-service 指标（Prometheus）

ingestion-service 已暴露 `actuator/prometheus`，关键指标：

| 指标 | 类型 | 阈值建议 |
|------|------|----------|
| `kafka_consumer_records_lag_max` | gauge | ≥ 10000 告警 |
| `spring_kafka_listener_seconds_max{result="success"}` | timer | p99 持续上升 |
| `spring_kafka_listener_seconds_count{result="failure"}` | counter | 1 分钟内增长 > N |
| `hikaricp_connections_active` | gauge | 接近 `maximum-pool-size` |
| `jvm_memory_used_bytes{area="heap"}` | gauge | 持续接近 `Xmx` |
| `process_cpu_usage` | gauge | 持续 > 0.8 |

### 3.2 Flink 指标

Flink 集群级与作业级指标见 [§6.4 监控与告警](#64-监控与告警)。

### 3.3 OceanBase

依赖 OB 自带 Prometheus / 监控平台：长事务、慢 SQL、连接数、磁盘使用率。

## 4. 容量规划

| 组件 | 触发扩容的迹象 | 扩容动作 |
|------|----------------|----------|
| ingestion-service | LAG 持续上涨、CPU > 80% | 增加副本（同 group），无需改代码；或提升 `listener.concurrency`（≤ 分区数） |
| Flink | BackPressure 持续 HIGH，sink 慢 | 见 [§6.5 集群扩缩容](#65-集群扩缩容) |
| Kafka（外部） | 单分区写入接近 broker 上限 | 由外部团队加分区，本系统配套提升消费并发 |
| OceanBase | 写入延迟、磁盘 > 80%、慢 SQL 增多 | 由 DBA 加节点 / 表分区 / 归档 |

注意：Kafka 分区数变更后，**原有 ODS 行的 `kafka_partition` 字段不会自动迁移**，对账时需考虑历史数据。

## 5. 常见运维操作

### 5.1 启停服务

```bash
# Spring Boot 服务（systemd）
systemctl start|stop|restart realtime-ingestion
systemctl start|stop|restart realtime-admin

# Spring Boot 服务（脚本启动方式，无 systemd）
./realtime-deploy/scripts/start-ingestion.sh
./realtime-deploy/scripts/start-admin.sh

# Flink 集群启停见 §6.2
```

`stop` 没有专用脚本时用 `pkill -f realtime-ingestion-service`。

### 5.2 临时关闭某张 ODS 表的同步

不需要停服务、不需要改代码：

```sql
UPDATE realtime_topic_config SET enabled = 0 WHERE topic_name = 'ods.goods_info';
```

最长 60 秒后（`realtime.topic-config.refresh-interval-ms`）该 topic 的消息会被消费者直接 ack 跳过。
重新启用同样 `enabled = 1`。

### 5.3 处理死信

1. 查询：

   ```bash
   curl 'http://<host>:18081/api/ingestion/dead-letters?status=NEW&page=1&pageSize=20'
   ```

2. 分析 `message_body` 与 `error_msg`，确认根因（见 [故障排查](troubleshooting.md)）。

3. 修复方式选其一：
   - **数据有问题**：让上游修数据后重发 → 死信状态置 PROCESSED。
   - **代码有问题**：修复并发版后，针对该消息构造 replay 任务。

4. 状态收尾：

   ```bash
   curl -XPOST -H 'Content-Type: application/json' \
     http://<host>:18081/api/ingestion/dead-letters/<id>/status \
     -d '{"status":"PROCESSED"}'
   ```

### 5.4 创建并跟踪重放任务

死信修复的标准流程：**创建任务 → worker 自动重放 → 死信状态自动回写**，
全流程由 `ReplayWorker`（`realtime.replay.*` 配置项）后台调度，无须人工拉数据。

#### 5.4.1 创建任务

```bash
curl -XPOST -H 'Content-Type: application/json' \
  http://<host>:18081/api/ingestion/replay-tasks \
  -d '{
    "topic": "ods.order_info",
    "partitionId": 2,
    "startOffset": 102345,
    "endOffset":   102350
  }'
```

任务初始状态 `NEW`。worker 默认每 30 秒轮询一次（`realtime.replay.poll-interval-ms`），
抢占成功后状态变为 `RUNNING`，完成时 `DONE`、失败时 `FAILED`。

#### 5.4.2 查询进度

```bash
curl 'http://<host>:18081/api/ingestion/replay-tasks?page=1&pageSize=20' | jq
```

或直接查表：

```sql
SELECT id, topic, partition_id, start_offset, end_offset, status, attempts,
       LEFT(error_msg, 80) AS error_msg, update_time
FROM realtime_replay_task
ORDER BY id DESC LIMIT 20;
```

状态机：

```
NEW ──► RUNNING ──► DONE
         │
         └──► FAILED ──► (POST /reset) ──► NEW
NEW ──► CANCELED      （POST /cancel）
```

#### 5.4.3 失败任务的处理

worker 默认最多尝试 3 次（`realtime.replay.max-attempts`），用尽后保持 `FAILED`。
排查 `error_msg` 后修复（修代码 / 修上游 / 改元数据），再重置：

```bash
curl -XPOST http://<host>:18081/api/ingestion/replay-tasks/<id>/reset
```

任务状态 `FAILED → NEW`，等待 worker 下一次调度。

#### 5.4.4 取消任务

只允许取消 `NEW` 状态的任务（`RUNNING` 必须等执行结束）：

```bash
curl -XPOST http://<host>:18081/api/ingestion/replay-tasks/<id>/cancel
```

#### 5.4.5 死信状态联动

任务 `DONE` 时，worker 会把对应 `(topic, partition, [start_offset, end_offset])`
区间内 `status='NEW'` 的死信记录批量置为 `PROCESSED`，无需手动维护：

```sql
SELECT topic, partition_id, COUNT(*)
FROM realtime_dead_letter
WHERE status = 'PROCESSED' AND update_time >= NOW() - INTERVAL 1 HOUR
GROUP BY topic, partition_id;
```

#### 5.4.6 临时关停 worker

故障演练或上下游切换时可以临时关闭 worker：

```yaml
realtime:
  replay:
    enabled: false
```

或改运行参数 `--realtime.replay.enabled=false` 后重启 ingestion-service。
关闭期间任务保留为 `NEW`，重新启用后自动续跑。

### 5.5 关键指标对账

`admin-service` 内置一个对账 worker（`ReconciliationWorker`），默认每 5 分钟跑一次，
对最近一段时间窗口内的 ODS 表与 ADS 关键指标各做一次对账，结果写入
`realtime_reconciliation_result`。也可以通过 REST 接口手工触发某次对账。

#### 5.5.1 对账类型

| 类型 | 说明 | 期望 vs 实际 |
|------|------|--------------|
| `ODS_VS_UPSTREAM` | 比对 ODS 表落库行数与上游 Kafka 区间内消息条数 | expected = `Kafka end-offset - begin-offset` 求和；actual = `realtime_topic_config` 关联的 ODS 表在窗口内 `COUNT(1)` |
| `ADS_VS_ODS`（单源） | `ads_order_city_minute` 与 ODS 重聚合，按 (stat_minute, city) 比对 | expected = ODS 重聚合（`pay_order_count`/`pay_amount`）；actual = ADS 表对应行 |
| `ADS_VS_ODS`（多 ODS 关联） | `ads_vip_pay_city_minute` 与 ODS 三表 JOIN 重聚合，按 (stat_minute, city, category) 比对 | expected = `ods_order_info × ods_user_info × ods_goods_info`（VIP+PAYED 过滤）；actual = ADS 表对应行 |

阈值由配置控制，默认条数差为 0、金额差为 0.01。差异在阈值内 `passed=1`，否则 `passed=0`。

#### 5.5.2 手工触发

```bash
# ODS vs 上游（例：检查最近一小时 ods_order_info）
curl 'http://<admin>:18080/api/admin/reconciliation/ods?table=ods_order_info&startTime=2026-05-17T10:00:00&endTime=2026-05-17T11:00:00&persist=true'

# ADS vs ODS（单源，分钟级订单指标）
curl 'http://<admin>:18080/api/admin/reconciliation/ads?table=ads_order_city_minute&startTime=2026-05-17T10:00:00&endTime=2026-05-17T11:00:00&persist=true'

# ADS vs ODS（多 ODS 关联，VIP 用户支付指标）
curl 'http://<admin>:18080/api/admin/reconciliation/ads?table=ads_vip_pay_city_minute&startTime=2026-05-17T10:00:00&endTime=2026-05-17T11:00:00&persist=true'

# 查看最近 50 条对账结果
curl 'http://<admin>:18080/api/admin/reconciliation/results?limit=50'
```

#### 5.5.3 SQL 直查对账结果

```sql
-- 最近一小时未通过的对账
SELECT recon_type, target_name, bucket_key,
       expected_count, actual_count, diff_count,
       expected_amount, actual_amount, diff_amount, create_time
FROM   realtime_db.realtime_reconciliation_result
WHERE  passed = 0
  AND  create_time >= NOW() - INTERVAL 1 HOUR
ORDER BY create_time DESC, ABS(diff_count) DESC;
```

#### 5.5.4 配置项

| 配置 | 默认 | 说明 |
|------|------|------|
| `realtime.reconciliation.worker.enabled` | true | 总开关 |
| `realtime.reconciliation.worker.fixed-delay-ms` | 300000 | 调度间隔（5 分钟） |
| `realtime.reconciliation.worker.window-minutes` | 5 | 对账时间窗口 |
| `realtime.reconciliation.worker.delay-minutes` | 2 | 后退分钟数，避免取到正在写入的窗口 |
| `realtime.reconciliation.worker.ods-tables` | `ods_order_info,ods_user_info` | 参与 ODS 对账的表（逗号分隔） |
| `realtime.reconciliation.worker.ads-tables` | `ads_order_city_minute,ads_vip_pay_city_minute` | 参与 ADS 对账的表（逗号分隔） |
| `realtime.reconciliation.ods.count-threshold` | 0 | ODS 对账允许的差异条数 |
| `realtime.reconciliation.ads.count-threshold` | 0 | ADS 对账允许的差异条数 |
| `realtime.reconciliation.ads.amount-threshold` | 0.01 | ADS 对账允许的金额差 |

#### 5.5.5 对账失败的常见原因

- **ODS 比上游少**：消息进了死信表（看 `realtime_dead_letter`）；或者上游有新分区但 ingestion-service 还未刷新 partition 列表。
- **ODS 比上游多**：极少见，通常是历史回放后死信也被处理了一遍但当时上游已扩分区。
- **ADS 比 ODS 少**：Flink 作业落后（看 `kafka_consumer_lag`）；或 watermark 设置过短把迟到数据丢了。
- **ADS 比 ODS 多**：作业未配置主键 upsert（检查 ADS 表是否有主键 + sink 是否走主键路径）。


## 6. Flink 集群运维

> Flink 集群部署细节见 [部署手册 §4](deployment-guide.md#4-flink-集群部署standalone-模式)。
> 本节聚焦在「装好之后怎么跑」。

### 6.1 关键路径与文件

部署手册中约定的标准路径，本节后续命令均基于这套约定：

| 路径 | 用途 |
|------|------|
| `/opt/flink/` | Flink 安装根目录（不要直接改） |
| `/opt/flink/bin/` | CLI（`flink`、`jobmanager.sh`、`taskmanager.sh`、`start-cluster.sh`） |
| `/opt/flink/conf/flink-conf.yaml` | 主配置 |
| `/opt/flink/conf/workers` | TM 主机列表（Standalone 集群） |
| `/opt/flink/conf/masters` | JM 列表 |
| `/opt/flink/log/` | 集群与作业日志 |
| `/data/flink/checkpoints/` | Checkpoint 目录（生产改为共享存储） |
| `/data/flink/savepoints/` | Savepoint 目录 |
| `/opt/realtime/` | 业务作业 jar 存放位置 |

操作人统一使用 `flink` 系统账号：`sudo -iu flink`。

### 6.2 集群启停

#### 6.2.1 systemd（推荐生产方式）

| 角色 | 节点 | 命令 |
|------|------|------|
| 启动 JM | JM 节点 | `systemctl start flink-jobmanager` |
| 启动 TM | 各 TM 节点 | `systemctl start flink-taskmanager` |
| 停止 JM | JM 节点 | `systemctl stop flink-jobmanager` |
| 停止 TM | 各 TM 节点 | `systemctl stop flink-taskmanager` |
| 看状态 | 任一节点 | `systemctl status flink-jobmanager` / `flink-taskmanager` |
| 看日志 | 任一节点 | `journalctl -u flink-jobmanager -f` |

#### 6.2.2 脚本方式（仅当未配 systemd）

```bash
sudo -iu flink

# 集群级（依赖 SSH 免密 + workers 文件）
/opt/flink/bin/start-cluster.sh
/opt/flink/bin/stop-cluster.sh

# 单节点
/opt/flink/bin/jobmanager.sh start | stop
/opt/flink/bin/taskmanager.sh start | stop
```

#### 6.2.3 启停顺序

启动：JM → 全部 TM → 业务作业。
停止：先 `flink stop`（带 savepoint）业务作业 → TM → JM。

> 严禁不停作业直接关 JM；TM 异常退出 Flink 会自动从 checkpoint 恢复，但 JM 单点宕机时所有作业都会失败。

### 6.3 集群与作业巡检

#### 6.3.1 集群级（每 5 分钟）

```bash
# 集群整体
curl -fsS http://<jm-host>:8081/overview | jq
# 关注字段：
# {
#   "taskmanagers": 2,            # 应等于配置的 TM 数
#   "slots-total":  8,
#   "slots-available": 6,         # 至少 ≥ 0；持续为 0 说明饱和
#   "jobs-running":  1,
#   "jobs-finished": 0,
#   "jobs-cancelled":0,
#   "jobs-failed":   0            # 必须为 0
# }

# TaskManager 列表
curl -fsS http://<jm-host>:8081/taskmanagers | jq '.taskmanagers[] | {id, status, slotsNumber, freeSlots}'

# 配置一致性（生产环境定期对比）
curl -fsS http://<jm-host>:8081/jobmanager/config | jq
```

#### 6.3.2 作业级（每 5 分钟 + 每次变更后）

```bash
# 列出全部 job
sudo -iu flink /opt/flink/bin/flink list

# 详情（按 jobId）
curl -fsS http://<jm-host>:8081/jobs/<jobId> | jq

# 关键关注：
# - "state": "RUNNING"               # 不应为 FAILED / RESTARTING / CANCELED
# - "vertices[*].metrics.read-records-per-second"  # source 流量是否符合预期
# - "vertices[*].backpressure-level": "ok"          # idle / ok 正常，high 预警
```

也可以从 admin-service 透传：

```bash
curl -fsS http://<admin-host>:18080/api/admin/flink/jobs | jq
```

#### 6.3.3 Checkpoint 巡检

```bash
# 查看作业的 checkpoint 历史
curl -fsS http://<jm-host>:8081/jobs/<jobId>/checkpoints | jq

# 关注：
# - latest.completed.status == "COMPLETED"
# - latest.completed.duration   不应突增到分钟级
# - counts.failed              累计失败数，告警阈值见 §6.4
```

健康基线：

| 指标 | 期望 |
|------|------|
| 最近一次 checkpoint 状态 | `COMPLETED` |
| Checkpoint duration | 通常 < 30 秒，长期 > 60 秒需排查反压 |
| Checkpoint size | 应稳定在某个量级；突增 5 倍以上要看 state 是否漏清理 |
| 距上次成功 | < 2 倍 checkpoint interval（默认 < 120 秒）|

### 6.4 监控与告警

#### 6.4.1 集群级关键指标

通过 Flink REST API 或 Prometheus reporter 采集：

| 指标 | 来源 | 阈值建议 |
|------|------|----------|
| `flink_jobmanager_numRunningJobs` | JM | 应 = 期望作业数；不一致告警 |
| `flink_jobmanager_taskSlotsTotal` / `taskSlotsAvailable` | JM | available 持续为 0 → 容量预警 |
| `flink_taskmanager_Status_JVM_Memory_Heap_Used` | TM | > 0.85 × Max → 告警 |
| `flink_taskmanager_Status_JVM_GC_Old_Time` | TM | 单位时间增长突增 → Full GC 频繁 |
| `flink_taskmanager_Status_Network_AvailableMemorySegments` | TM | 持续接近 0 → 网络栈打满 |

#### 6.4.2 作业级关键指标

| 指标 | 含义 | 阈值建议 |
|------|------|----------|
| `flink_jobmanager_job_uptime` | 作业存活时长 | 突变到 0 → 重启发生 |
| `flink_jobmanager_job_numRestarts` | 重启次数 | 1 小时 > 3 次告警 |
| `flink_jobmanager_job_lastCheckpointDuration` | 最近 cp 耗时 | p95 翻倍告警 |
| `flink_jobmanager_job_lastCheckpointSize` | 最近 cp 大小 | 5 倍突增告警 |
| `flink_jobmanager_job_numberOfFailedCheckpoints` | 失败 cp 数 | 5 分钟内累计 ≥ 1 告警 |
| `flink_taskmanager_job_task_operator_KafkaSourceReader_records-lag-max` | Source LAG | ≥ 10000 告警 |
| `flink_taskmanager_job_task_buffers_inPoolUsage` | 输入缓冲使用率 | 持续 > 0.9 → 反压 |
| `flink_taskmanager_job_task_buffers_outPoolUsage` | 输出缓冲使用率 | 持续 > 0.9 → 下游慢 |

> 启用 Prometheus reporter（生产推荐）：
>
> ```yaml
> # /opt/flink/conf/flink-conf.yaml 追加
> metrics.reporters: prom
> metrics.reporter.prom.factory.class: org.apache.flink.metrics.prometheus.PrometheusReporterFactory
> metrics.reporter.prom.host: 0.0.0.0
> metrics.reporter.prom.port: 9249-9259
> ```
>
> 把对应 jar `/opt/flink/opt/flink-metrics-prometheus-1.19.3.jar` 软链到 `lib/`，重启集群。

#### 6.4.3 日志告警

```bash
# 关键 ERROR 关键字（关注 30 分钟窗口）
journalctl -u flink-jobmanager --since '30 min ago' | grep -E 'ERROR|FATAL|Caused by'
journalctl -u flink-taskmanager --since '30 min ago' | grep -E 'ERROR|FATAL|Caused by'

# 集群文件日志位置
ls -lt /opt/flink/log/flink-flink-*.log | head
```

建议接入企业日志平台（ELK / Loki）按关键字告警：

| 关键字 | 含义 |
|--------|------|
| `Lost connection to TaskManager` | TM 失联 |
| `Could not retrieve checkpoint` | cp 元数据问题 |
| `OutOfMemoryError` | 堆 / 直接内存爆 |
| `RestoreFailed` / `Restoring failed` | 状态恢复失败 |
| `Cannot establish connection` | 下游（OB）不可达 |

### 6.5 集群扩缩容

#### 6.5.1 扩容 TaskManager（增加节点）

适用：BackPressure 持续 HIGH、`slots-available` 长期为 0、新增作业无槽可用。

1. 在新节点上按 [部署手册 §4.1–4.5](deployment-guide.md#4-flink-集群部署standalone-模式) 装好 Flink 与 systemd。
2. 在 JM 节点的 `/opt/flink/conf/workers` 末尾追加新节点 hostname。
3. 在新节点启动 TM：
   ```bash
   sudo systemctl enable --now flink-taskmanager
   ```
4. 校验：
   ```bash
   curl -fsS http://<jm-host>:8081/taskmanagers | jq '.taskmanagers | length'
   ```
   数字应 +1。新 TM 会自动注册，已运行作业不会自动迁移到新槽位 —— 必须**重启作业**或等下一次自动重启时才会重新分配（见 §6.6 升级流程）。

#### 6.5.2 缩容 TaskManager（下线节点）

> 缩容会触发作业 failover，必须在低峰执行并提前通知。

1. 把目标 TM 标为不再被 `start-cluster.sh` 拉起：从 `workers` 列表移除该 hostname。
2. 在该节点：
   ```bash
   sudo systemctl stop flink-taskmanager
   sudo systemctl disable flink-taskmanager
   ```
3. 作业会重启并使用其它 TM 的槽位。如果剩余槽位不足，作业进入 RESTARTING 直至成功或重启次数耗尽。
4. 必要时下线前先扩容，保证总槽位数足够。

#### 6.5.3 调整作业并行度

并行度变更**不能在线**完成，需要走 savepoint：

```bash
# 1) 停作业 + 触发 savepoint
sudo -iu flink /opt/flink/bin/flink stop \
  --savepointPath file:///data/flink/savepoints \
  <jobId>

# 2) 用新并行度重启
sudo -iu flink /opt/flink/bin/flink run \
  -s file:///data/flink/savepoints/savepoint-<id>-<rand> \
  -p 12 \
  -c com.example.realtime.flink.OrderCityMinuteAggJob \
  /opt/realtime/realtime-flink-jobs-1.0.0-SNAPSHOT.jar \
  --kafka.bootstrap ... --jdbc.url ... --jdbc.password ...
```

注意：

- 并行度上限 = Kafka 分区数 × 并行算子允许的扩展系数（通常上限就是分区数）。
- 状态键有 keyBy 的算子，并行度变更后 state 会做 reshuffle，savepoint 时间会拉长。

### 6.6 作业生命周期

#### 6.6.1 提交作业

提交命令、参数详见 [部署手册 §9](deployment-guide.md#9-flink-作业部署)。提交后必做：

- [ ] `flink list` 显示作业为 RUNNING
- [ ] 1–2 分钟内出现一次 COMPLETED checkpoint
- [ ] 业务测试消息能产出 ADS 数据

#### 6.6.2 优雅停止（保留 state）

```bash
sudo -iu flink /opt/flink/bin/flink stop \
  --savepointPath file:///data/flink/savepoints \
  <jobId>
# 输出末尾会打印 savepoint 路径，记录到变更单
```

封装脚本：

```bash
./realtime-deploy/scripts/stop-flink-job.sh <jobId> file:///data/flink/savepoints
```

#### 6.6.3 强制取消（不保留 state）

仅在作业卡死、savepoint 失败时使用。**ADS 结果可能丢失最近一窗的更新**。

```bash
sudo -iu flink /opt/flink/bin/flink cancel <jobId>
```

#### 6.6.4 从 savepoint / checkpoint 恢复

```bash
# 从指定 savepoint
sudo -iu flink /opt/flink/bin/flink run \
  -s file:///data/flink/savepoints/savepoint-<id>-<rand> \
  -c com.example.realtime.flink.OrderCityMinuteAggJob \
  /opt/realtime/realtime-flink-jobs-*.jar [args...]

# 从最新 retained checkpoint
ls -lt /data/flink/checkpoints/<jobId>/chk-* | head
sudo -iu flink /opt/flink/bin/flink run \
  -s file:///data/flink/checkpoints/<jobId>/chk-<n> \
  -c com.example.realtime.flink.OrderCityMinuteAggJob \
  /opt/realtime/realtime-flink-jobs-*.jar [args...]

# 允许部分 state 不匹配（增删算子时）
flink run -s ... --allowNonRestoredState ...
```

#### 6.6.5 升级作业代码

标准流程：

1. 提前在测试环境用同 savepoint 验证 state 兼容。
2. 生产 savepoint：`flink stop --savepointPath ... <jobId>`，记录路径。
3. `flink run -s <savepoint> -c <main> <new-jar> [args...]`。
4. 巡检（§6.3）首次 cp 完成后，业务方验证 ADS。
5. 24 小时观察期后清理旧 jar / 旧 savepoint。

回滚：用步骤 2 记录的 savepoint + 旧 jar 重新 `flink run -s ...`。

#### 6.6.6 通过 admin-service 统一管理多场景作业

`admin-service` 提供了一组 REST 接口，把元数据表 `realtime_job_config` 与 Flink REST
绑定起来，便于在控制台 / 脚本里集中启停多个场景。新增场景只要在
`realtime_job_config` 登记一行（`job_name`、`job_class`、`jar_path`、
`program_args`、`parallelism`、`savepoint_dir`），其它步骤无需修改。

| 操作 | 接口 | 行为 |
|------|------|------|
| 列已注册作业 | `GET  /api/admin/jobs` | 直接读 `realtime_job_config` |
| 列运行视图 | `GET  /api/admin/flink/jobs/runtime` | 元数据 + Flink `/jobs/overview` 关联展示当前状态 |
| 启动作业 | `POST /api/admin/flink/jobs/{name}/start` | 上传 `jar_path` 指向的 jar、`runJar` 提交、回写 `flink_jar_id` 与 `last_job_id` |
| 优雅停 + savepoint | `POST /api/admin/flink/jobs/{name}/stop` | 调用 Flink `POST /jobs/{jid}/stop`，可指定 `savepoint_dir` |
| 强制取消 | `POST /api/admin/flink/jobs/{name}/cancel` | 调用 Flink `PATCH /jobs/{jid}?mode=cancel` |

示例：

```bash
# 启动一个新场景：先在 realtime_job_config 登记，然后调用 start
curl -X POST http://<admin>:18080/api/admin/flink/jobs/vip_pay_city_minute_agg/start

# 看运行状态（汇总 Flink overview）
curl http://<admin>:18080/api/admin/flink/jobs/runtime | jq '.data[] | {jobName, runtimeState, lastJobId}'

# 触发 savepoint 并停止（路径取自 savepoint_dir）
curl -X POST http://<admin>:18080/api/admin/flink/jobs/order_city_minute_agg/stop
```

注意事项：

- `jar_path` 是 admin-service 应用机本地路径，必须 admin 进程可读。多场景共用一个
  jar 时也填同一个路径。
- 上传后的 `flink_jar_id` 仅作记录用途，stop 后下次 start 会重新上传以确保版本对齐。
- 接口 stop / cancel 实际是异步的（Flink 触发 savepoint 是异步动作），admin
  侧会立刻清空 `last_job_id`，作业最终状态请通过 `runtime` 视图复核。
- 不要绕过 admin 直接 `flink stop` 或 `flink run`，否则元数据中的 `last_job_id`
  会与集群实际 jobId 不一致，需手工 `UPDATE` 修复。



| 项 | 策略 |
|----|------|
| Checkpoint 间隔 | 60 秒（生产建议 30–120 秒） |
| Checkpoint 模式 | `RETAIN_ON_CANCELLATION`，作业取消后保留最近一份 |
| Savepoint 保留 | 30 天，超期由清理脚本删除 |
| Checkpoint 保留 | 默认 1 份；上线 / 升级前手动备份对应 chk-N 目录 |
| 存储 | 生产必须共享存储（HDFS / 对象存储 / NFS），否则 JM 切机后无法恢复 |

清理示例（按变更单中预留 30 天）：

```bash
find /data/flink/savepoints -mindepth 1 -maxdepth 1 -mtime +30 -exec rm -rf {} \;
```

`/data/flink/checkpoints/<jobId>/` 在作业取消后只保留最新 chk-N 目录，可在确认作业不再使用后整体删除。

### 6.8 节点故障处理

#### 6.8.1 TaskManager 失联

现象：JM Web UI 中 TM 数量减少；作业进入 RESTARTING。

```bash
# 在失联节点
sudo systemctl status flink-taskmanager
journalctl -u flink-taskmanager -n 200

# 常见原因
# - OOM：dmesg | tail，看是否 OOMKiller
# - 磁盘满：df -h /opt/flink /data/flink
# - 与 JM 网络不通：nc -vz <jm-host> 6123
```

恢复步骤：

1. 修复根因（释放内存 / 扩容磁盘 / 修网络）。
2. `sudo systemctl restart flink-taskmanager`。
3. 等待作业 RUNNING 状态恢复。

如果 TM 短期内无法恢复，把节点从 `workers` 移除并扩一台新机进来（§6.5.1）。

#### 6.8.2 JobManager 故障

JM 是 Standalone 模式下的单点。它宕掉时所有作业都会失败。

```bash
# 在 JM 节点
sudo systemctl status flink-jobmanager
journalctl -u flink-jobmanager -n 500
ls -lt /opt/flink/log/flink-flink-standalonesession-*.log | head
```

常见原因 + 处理：

| 原因 | 处理 |
|------|------|
| OOM | 调大 `jobmanager.memory.process.size` 后重启 |
| 端口被占用（8081 / 6123） | `ss -lntp | grep -E '8081|6123'`，杀占用进程或换端口 |
| Checkpoint 存储不可写 | 修复存储后重启 |
| Linux OOMKiller | dmesg + 增加 memory limit + 上 cgroup 隔离 |

恢复：

1. `sudo systemctl restart flink-jobmanager`。
2. 等 `/overview` 200 后，按需重新提交作业。如果作业 jar 已发布且 retained checkpoint 还在，建议从 retained chk 恢复（§6.6.4）。

> 关键作业建议启用 ZooKeeper / K8s HA，本最小版本不展开。

#### 6.8.3 Checkpoint 持续失败

```bash
# 看作业最近的 cp 详情
curl -fsS http://<jm-host>:8081/jobs/<jobId>/checkpoints | jq '.history[0:5]'
```

排查思路：

1. **下游慢**（OceanBase 反压）：见 [故障排查 §6.2](troubleshooting.md#62-oceanbase-写入慢)。
2. **Checkpoint 存储不可写**：检查 `state.checkpoints.dir` 路径权限、磁盘空间。
3. **State 过大**：临时把 cp interval 拉长到 5 分钟，先不让作业失败，再根因治理。
4. **重启次数耗尽**：作业进入 FAILED；先临时把 `restart-strategy.fixed-delay.attempts` 调大或改为 `failure-rate`，争取人工介入时间。

### 6.9 升级 Flink 自身版本

**不在日常运维范围**，必须经评审：

1. 测试环境完整跑通业务作业 + 升级回归。
2. 生产滚动升级顺序：先 TM 再 JM；保留旧版本目录（`/opt/flink-1.19.3.bak`）。
3. 升级前给所有作业打 savepoint。
4. 失败回滚：旧目录软链回 `/opt/flink`，重启 systemd。

升级期间业务作业必然中断（取决于停 → 起的时间），告知业务方。

### 6.10 速查命令表

| 操作 | 命令 |
|------|------|
| 集群健康 | `curl http://<jm>:8081/overview` |
| 列作业 | `flink list` |
| 看作业详情 | `curl http://<jm>:8081/jobs/<jobId>` |
| 看 cp 历史 | `curl http://<jm>:8081/jobs/<jobId>/checkpoints` |
| 优雅停 + savepoint | `flink stop --savepointPath <dir> <jobId>` |
| 强制取消 | `flink cancel <jobId>` |
| 恢复作业 | `flink run -s <savepoint-or-chk> -c <main> <jar> [args]` |
| 重启 JM | `systemctl restart flink-jobmanager` |
| 重启 TM | `systemctl restart flink-taskmanager` |
| 实时 JM 日志 | `journalctl -u flink-jobmanager -f` |
| 实时 TM 日志 | `journalctl -u flink-taskmanager -f` |
| 文件日志位置 | `/opt/flink/log/` |

## 7. 备份与恢复

### 7.1 OceanBase

策略由 DBA 制定，下面是建议基线：

| 表 | 频率 | 保留 |
|----|------|------|
| `ods_*` | 每日全量 + 增量 | 30 天 |
| `ads_*` | 每日全量 | 90 天 |
| `realtime_*`（元数据 / 死信 / 重放） | 每日全量 | 永久 |

### 7.2 Kafka

依赖企业 Kafka 的归档机制（如 Tiered Storage / 镜像集群）。
本系统不要求长期保留 Kafka 数据，但保留时间应**至少 ≥ 排障窗口**（建议 7 天）。

### 7.3 Flink Checkpoint / Savepoint

详见 [§6.7](#67-savepoint--checkpoint-管理)。要点：

- Checkpoint 设置 `RETAIN_ON_CANCELLATION`，作业取消后保留。
- 上线 / 变更前必须 `flink stop --savepointPath`，savepoint 路径写入变更单。
- savepoint 保留 30 天，过期由清理脚本删除。
- 关键作业的 savepoint 跨集群备份（不同存储介质）。

## 8. 变更管理

| 变更类型 | 流程 |
|----------|------|
| 新增 ODS 表 | DDL + 元数据 + 代码（Service 子类）→ 测试环境验证 → 生产 |
| 新增 ADS 场景 | DDL + SQL 目录 → 测试环境提交作业 → 生产用同一 jar 提交 |
| 调整 Hikari / Kafka 并发 | 直接改 yml + 滚动重启 |
| 调整 Flink 并行度 | savepoint 停 + 新参数提交（[§6.5.3](#653-调整作业并行度)） |
| Flink 集群扩缩 TM | [§6.5.1](#651-扩容-taskmanager增加节点) / [§6.5.2](#652-缩容-taskmanager下线节点) |
| 升级作业 jar | savepoint + `flink run -s`（[§6.6.5](#665-升级作业代码)） |
| 升级 Flink 版本 | 完整回归测试，[§6.9](#69-升级-flink-自身版本) |
| 升级依赖版本 | 走完整回归测试 |

任何变更必须有：变更单、影响面、回滚方案、值班联系人、savepoint 路径（如涉及）。

## 9. 灾难恢复（DR）演练

每季度演练一次，至少覆盖：

1. **OceanBase 不可用**
   - 期望：ingestion 不挂、死信入库、Flink 自动重启 + 从最近 checkpoint 续跑。
   - 关注：cp 持续失败时是否触发告警。

2. **Kafka 丢分区或滞后**
   - 期望：Kafka 恢复后系统自然续跑；上线前确认 retention 足够。

3. **应用机宕机**
   - 期望：systemd 自动重启，多副本无影响。

4. **Flink TaskManager 宕机**（[§6.8.1](#681-taskmanager-失联)）
   - 期望：作业自动重启到其他 TM；剩余槽位不足时进入 RESTARTING 队列。

5. **Flink JobManager 宕机**（[§6.8.2](#682-jobmanager-故障)）
   - 期望：JM 重启后从 retained checkpoint 恢复；记录 RTO（应 < 10 分钟）。

6. **Checkpoint 存储故障（HDFS / 对象存储）**
   - 期望：作业 cp 失败 → 触发告警；存储恢复后人工 `flink run -s <最近 chk>`。

每次演练记录 RTO（恢复时间）和 RPO（数据丢失），并据此调整告警阈值。

## 10. 安全与审计

- **凭据**：所有连接串、密码必须放在 secret manager；`/etc/realtime/*.env` 权限 600，仅 `realtime` 用户可读。
- **OceanBase 账号最小化**：业务账号默认不含 DDL 权限。
- **Kafka ACL**：限定 group 与 topic 范围。
- **Flink Web UI**：默认无鉴权，生产环境必须套反向代理 + 认证（Nginx + Basic Auth / OAuth2 Proxy）。
- **审计**：admin 接口建议接入网关 + 鉴权 + 操作日志（第一版未内置）。
- **日志**：避免在日志里打全部消息体，已限制 `error_msg` 不超过 4000 字符。

## 11. 接口运维速查

| 用途 | 接口 |
|------|------|
| 健康检查 | `GET /api/ingestion/health` / `GET /api/admin/health` |
| 详细健康 | `GET /actuator/health` |
| 指标 | `GET /actuator/prometheus` |
| 死信查询 | `GET /api/ingestion/dead-letters?status=NEW` |
| 死信状态更新 | `POST /api/ingestion/dead-letters/{id}/status` |
| 创建重放任务 | `POST /api/ingestion/replay-tasks` |
| 查重放任务 | `GET /api/ingestion/replay-tasks` |
| 重置失败重放任务 | `POST /api/ingestion/replay-tasks/{id}/reset` |
| 取消待执行重放任务 | `POST /api/ingestion/replay-tasks/{id}/cancel` |
| topic 配置 | `GET /api/admin/topics` |
| job 配置 | `GET /api/admin/jobs` |
| Flink 作业列表（透传） | `GET /api/admin/flink/jobs` |
| Flink 作业运行视图（元数据 + Flink 状态） | `GET /api/admin/flink/jobs/runtime` |
| 启动 Flink 作业 | `POST /api/admin/flink/jobs/{name}/start` |
| 优雅停作业（出 savepoint） | `POST /api/admin/flink/jobs/{name}/stop` |
| 取消作业（不出 savepoint） | `POST /api/admin/flink/jobs/{name}/cancel` |
| 触发 ODS 对账 | `GET /api/admin/reconciliation/ods?table=&startTime=&endTime=&persist=` |
| 触发 ADS 对账 | `GET /api/admin/reconciliation/ads?table=&startTime=&endTime=&persist=` |
| 查对账结果 | `GET /api/admin/reconciliation/results?reconType=&targetName=&limit=` |
| Flink 集群概览（直连） | `GET http://<jm>:8081/overview` |
| Flink 作业详情（直连） | `GET http://<jm>:8081/jobs/<jobId>` |
| Flink Checkpoint 历史 | `GET http://<jm>:8081/jobs/<jobId>/checkpoints` |

## 12. 联系人 / 升级路径（按企业实际填写）

| 层级 | 角色 | 联系方式 | SLA |
|------|------|----------|-----|
| L1 | 值班 | 电话 / 群 | 5 分钟内响应 |
| L2 | SRE / 平台 | 电话 | 30 分钟到场 |
| L3 | 开发 owner | 邮件 + 电话 | 1 小时响应 |
| DBA | OB 团队 | 电话 | 与 L2 同等 |
| Kafka | 外部 Kafka 团队 | 工单 + 群 | 按 SLA 协议 |
