# 故障排查手册（Troubleshooting）

> 面向：值班工程师、SRE。
> 目标：症状 → 定位思路 → 快速恢复 → 根因分析。

## 0. 排查总流程

```mermaid
flowchart TD
    Start[告警 / 用户反馈] --> Collect[收集症状]
    Collect --> Class{属于哪条链路}
    Class -->|消费 / 写 ODS| ODS[ODS 链路排查]
    Class -->|实时聚合| FLINK[Flink 链路排查]
    Class -->|查询接口| API[API 排查]
    ODS --> Recover[恢复 + 记录]
    FLINK --> Recover
    API --> Recover
    Recover --> RCA[根因分析 + 改进]
```

排查时**先恢复服务，再做根因分析**。

## 1. 关键日志位置

| 服务 | 默认日志 | 备注 |
|------|----------|------|
| ingestion-service | `<APP_HOME>/ingestion-service.log`（脚本启动）或 systemd journal | 已带 MDC `kafkaCoord` |
| admin-service | `<APP_HOME>/admin-service.log` | |
| Flink JM/TM | Flink Web UI → Logs / Stderr 或 `/opt/flink/log/` | 重启会被覆盖 |
| OceanBase | OB 自带审计 / 慢日志 | DBA 提供 |

按消息维度 grep：

```bash
grep 'ods\.order_info-3-12345' ingestion-service.log
```

`ods.order_info-3-12345` 即 `topic-partition-offset`，这是定位单条消息全链路日志的最快办法。

## 2. 症状速查表

| 症状 | 最可能原因 | 跳转 |
|------|------------|------|
| ingestion 启动失败：`Caused by: java.net.ConnectException` | Kafka / OB 不可达 | [§3.1](#31-启动期连接失败) |
| 启动失败：`Could not resolve placeholder 'DB_URL'` | prod profile 没注入环境变量 | [§3.2](#32-环境变量缺失) |
| 启动失败：Mybatis Mapper 找不到 | XML 路径不对 / classpath 缺资源 | [§3.3](#33-mybatis-mapper-未找到) |
| LAG 持续增长 | 消费跟不上 / OB 慢 | [§4.1](#41-消费滞后) |
| 死信暴涨且都是 `JsonParseException` | 上游消息格式变了 | [§4.2](#42-反序列化失败) |
| 死信 `IllegalArgumentException: 未在 realtime_topic_config 中注册` | 新表没登记 | [§4.3](#43-未注册表) |
| 同一条消息反复死信 | 反序列化失败 + 重试逻辑 | [§4.4](#44-同一条消息反复进死信) |
| ODS 没数据，但 LAG 是 0 | topic 被禁用 / 路由不存在 | [§4.5](#45-数据没写入但-lag-为-0) |
| Flink 作业 FAILED | 见 Exceptions | [§5.1](#51-flink-作业失败failed) |
| Flink 持续 BackPressure HIGH | sink 写不动 | [§5.2](#52-flink-反压持续backpressure-high) |
| ADS 表无新数据 | watermark 没推进 / 作业挂了 | [§5.3](#53-ads-表停止更新) |
| Flink Checkpoint 持续失败 | 下游慢 / 存储不可写 / state 过大 | [§5.4](#54-checkpoint-持续失败) |
| /actuator/health 返回 500 | DataSource / Kafka 异常 | [§6.1](#61-actuator-报错) |
| OceanBase 写入超时 | OB 慢 / 连接池打满 | [§6.2](#62-oceanbase-写入慢) |
| 对账结果连续 `passed=0` | 死信未清理 / Flink lag / 主键 upsert 异常 | [§7.A](#7a-对账持续失败) |
| `/api/admin/flink/jobs/<name>/start` 返回 `FLINK_JAR_NOT_FOUND` | 元数据 `jar_path` 在 admin 应用机上不存在 | 检查路径是否被部署脚本同步过去 |
| `/api/admin/flink/jobs/<name>/stop` 返回 `JOB_NOT_RUNNING` | 元数据 `last_job_id` 为空（曾经被 cancel 或绕过 admin 改过） | 通过 Flink Web UI 拿真实 jobId 后 `UPDATE realtime_job_config SET last_job_id=...` |

## 3. 启动期问题

### 3.1 启动期连接失败

`Caused by: org.springframework.kafka.KafkaException: Failed to start ...` 或 `Cannot get a connection, pool error`：

1. 在应用机上 telnet：

   ```bash
   nc -vz <kafka-host> 9092
   nc -vz <ob-host> 2881
   ```

2. 检查防火墙、安全组、Kafka advertised listener 与应用机是否互通。
3. OB 用户密码错误会报 `Access denied for user`，需要 DBA 复核。
4. **不要重试启动 5 次以上来等待网络恢复**，先确认依赖正常。

### 3.2 环境变量缺失

prod profile 的 `${DB_URL}` 等没有默认值，启动会报：

```
Could not resolve placeholder 'DB_URL' in value "${DB_URL}"
```

处理：

```bash
systemctl cat realtime-ingestion         # 看 EnvironmentFile 是否加载
sudo cat /etc/realtime/ingestion.env     # 确认变量存在
sudo systemctl restart realtime-ingestion
```

### 3.3 MyBatis Mapper 未找到

`org.apache.ibatis.binding.BindingException: Invalid bound statement (not found)`：

- Mapper 接口位置：`<module>.mapper.*Mapper.java`，加 `@Mapper`。
- XML 位置：`<module>/src/main/resources/mapper/*.xml`，namespace 与接口全限定名一致。
- `application.yml` 的 `mybatis.mapper-locations: classpath:mapper/*.xml` 是否被覆盖。
- jar 内确认 XML 已被打包：

  ```bash
  unzip -l realtime-ingestion-service-*.jar | grep -i mapper
  ```

## 4. ODS 链路问题

### 4.1 消费滞后

定位顺序：

1. 看 ingestion-service CPU / 网络是否打满。
2. 看 OceanBase 写入是否变慢（DBA 视角）。
3. 看 LAG 是否集中在某些分区：

   ```bash
   kafka-consumer-groups.sh --bootstrap-server ... \
     --describe --group realtime-ingestion-group
   ```

4. 调高消费并发：`spring.kafka.listener.concurrency`（≤ 分区数）+ 滚动重启。
5. 持续滞后则横向扩 ingestion-service 副本。

### 4.2 反序列化失败

死信表大量 `JsonParseException` / `MismatchedInputException`：

- 立即停止该 topic 的同步：

  ```sql
  UPDATE realtime_topic_config SET enabled = 0 WHERE topic_name = 'ods.xxx';
  ```

- 拉取一条原始消息看 schema 是否变化：

  ```bash
  kafka-console-consumer.sh --bootstrap-server ... \
    --topic ods.xxx --max-messages 1
  ```

- 与上游确认是否擅自变更字段；恢复方案见上下游契约。
- 上游修复后，重新打开同步并重放死信范围。

### 4.3 未注册表

死信 `error_msg`：`未在 realtime_topic_config 中注册的 table: xxx`。

- 该 table 没有在 `realtime_topic_config` 中登记，分发消费者拒绝处理。
- 处理：

  ```sql
  INSERT INTO realtime_topic_config (topic_name, table_name, pk_column)
  VALUES ('ods.xxx', 'ods_xxx', 'xxx_id');
  ```

- 同时确认对应的 `XxxUpsertService` 子类已部署到运行中的 jar。

### 4.4 同一条消息反复进死信

现象：死信表同一 `(topic, partition, offset)` 多条记录。

原因：默认情况下反序列化错误不会重试，**但**该消息的 offset 不会因此前进。
检查：

- `realtime.consumer.retry.attempts` 是否被改成 > 0。
- 消费方法是否抛非 `IllegalArgumentException` 异常（例如 OB 临时不可用）。

排查与修复：

```bash
# 临时减小重试，让消息尽快入死信
# yml: realtime.consumer.retry.attempts: 0
# 滚动重启

# 必要时手工跳过：
kafka-consumer-groups.sh --bootstrap-server ... \
  --group realtime-ingestion-group \
  --reset-offsets --to-offset <bad-offset+1> \
  --topic ods.xxx:<partition> --execute
```

跳过的消息务必通过死信表追溯入库。

### 4.5 数据没写入，但 LAG 为 0

可能原因：

1. **topic 被禁用**：`SELECT enabled FROM realtime_topic_config WHERE topic_name = ?`，0 表示被跳过。
2. **table 路由不存在**：消息会进死信，查 `realtime_dead_letter`。
3. **逻辑删除被触发**：`op='d'` 时 `is_deleted` 被置 1，业务方查询要带 `is_deleted=0`。

```sql
SELECT * FROM ods_xxx WHERE xxx_id = ? AND is_deleted = 0;
SELECT * FROM realtime_dead_letter WHERE topic = 'ods.xxx' ORDER BY id DESC LIMIT 5;
```

## 5. Flink 链路问题

> 本节命令统一使用 `/opt/flink/bin/flink`、`file:///data/flink/checkpoints`、
> `file:///data/flink/savepoints`，与 [部署手册 §4](deployment-guide.md#4-flink-集群部署standalone-模式)
> 和 [运维手册 §6](operations-manual.md#6-flink-集群运维) 保持一致。
> 作业账号：`sudo -iu flink`。

### 5.1 Flink 作业失败（FAILED）

#### 5.1.1 现象

- Flink Web UI（`http://<jm-host>:8081`）→ 作业 State = `FAILED`，或反复 `RESTARTING → FAILED`。
- `flink list` 显示作业不在 RUNNING 列表。
- ADS 表停止更新（参见 §5.3）。

#### 5.1.2 第一步：拿到异常堆栈

```bash
# 方式 1：Web UI → Job → Exceptions（信息最完整）

# 方式 2：REST API
curl -fsS http://<jm-host>:8081/jobs/<jobId>/exceptions | jq

# 方式 3：systemd 日志
journalctl -u flink-jobmanager --since '30 min ago' | grep -E 'ERROR|Caused by'
journalctl -u flink-taskmanager --since '30 min ago' | grep -E 'ERROR|Caused by'

# 方式 4：文件日志
ls -lt /opt/flink/log/flink-flink-*.log | head
tail -n 500 /opt/flink/log/flink-flink-standalonesession-*.log
```

#### 5.1.3 常见错误对照

| 异常关键字 | 根因 | 处理 |
|------------|------|------|
| `Connection refused: ob-host:2881` | OceanBase 不可达 | 等 OB 恢复，Flink 会按 `restart-strategy.fixed-delay` 自动重启；OB 持续不可用见 §6.2 |
| `Communications link failure` / `The driver was unable to create a connection` | OB 抖动或连接被 kill | 同上；JDBC sink 的 `sink.max-retries` 已配置，短抖动可自动恢复 |
| `Could not find any factory for identifier 'kafka' / 'jdbc'` | jar 里缺连接器，或集群同时存在多个版本 | 确认 shaded jar 含连接器：`unzip -l realtime-flink-jobs-*.jar \| grep KafkaDynamicTableFactory`；同时检查 `/opt/flink/lib/` 没有手工塞入冲突 jar |
| `IllegalArgumentException: SQL 占位符未提供值: ${...}` | 提交时漏传参数 | 命令行补 `--key value`，参考 `sql/<scenario>/job.properties` 中所有 key |
| `java.io.FileNotFoundException: sql/...` | `--sql-dir` 指向的目录在 jar 内不存在 | `unzip -l realtime-flink-jobs-*.jar \| grep '^.*sql/'` 核对 |
| `NoSuchMethodError` / `ClassCastException` | Flink 版本不匹配 | 本项目要求 1.19.3，确认 `/opt/flink/` 安装版本与 jar 编译时一致 |
| `Lost connection to TaskManager` | TM 失联 | 见 [运维手册 §6.8.1](operations-manual.md#681-taskmanager-失联) |
| `Could not retrieve checkpoint` / `RestoreFailed` | Checkpoint 元数据损坏或路径不可达 | 见 §5.4 |

#### 5.1.4 通用恢复流程

> 优先从 retained checkpoint 恢复，能保住 state 与窗口；只在确实无法恢复时才重新提交。

```bash
sudo -iu flink

# 1) 找最近一次 retained checkpoint
ls -lt /data/flink/checkpoints/<jobId>/chk-* | head -5

# 2) 从该 chk 恢复
/opt/flink/bin/flink run \
  -s file:///data/flink/checkpoints/<jobId>/chk-<n> \
  -c com.example.realtime.flink.OrderCityMinuteAggJob \
  /opt/realtime/realtime-flink-jobs-1.0.0-SNAPSHOT.jar \
  --kafka.bootstrap kafka-1.biz:9092,kafka-2.biz:9092,kafka-3.biz:9092 \
  --jdbc.url 'jdbc:oceanbase://ob-host:2881/realtime_db?...' \
  --jdbc.username realtime_user \
  --jdbc.password '<prod>'

# 3) 巡检（应在 1–2 分钟内出现新 cp）
curl -fsS http://<jm-host>:8081/jobs/<newJobId>/checkpoints | jq '.history[0]'
```

如果是代码 / SQL 变更后引发的失败，且新版本与旧 state 不兼容：

```bash
# 加 --allowNonRestoredState 忽略已删除算子的 state
/opt/flink/bin/flink run \
  -s file:///data/flink/savepoints/savepoint-... \
  --allowNonRestoredState \
  -c com.example.realtime.flink.OrderCityMinuteAggJob \
  /opt/realtime/realtime-flink-jobs-*.jar [args...]
```

如果 retained checkpoint 也无法恢复（极少发生），从 Kafka 当前 offset 重新启动并以**重消费历史范围**作为兜底：

```bash
/opt/flink/bin/flink run -d \
  -c com.example.realtime.flink.OrderCityMinuteAggJob \
  /opt/realtime/realtime-flink-jobs-*.jar [args...]
# 失去原 state，业务方需评估窗口结果丢失影响
```

### 5.2 Flink 反压持续（BackPressure HIGH）

#### 5.2.1 现象

- Web UI → Job → 任一节点 BackPressure 一栏长时间为 `HIGH`。
- Source `numRecordsInPerSecond` 远低于上游写入速率。
- Kafka 消费组 LAG 持续增长。
- Checkpoint duration 拉长甚至开始失败。

#### 5.2.2 定位瓶颈算子

按数据流方向（Source → Operator → Sink）依次看 BackPressure：

```bash
# 方式 1：Web UI → Job → 点开各算子 → BackPressure 颜色
# 方式 2：REST API
curl -fsS "http://<jm-host>:8081/jobs/<jobId>" | jq '.vertices[] | {name, status: .status, backpressure: ."backpressure-level"}'
```

第一个出现 `HIGH` 的算子，**它的下游就是瓶颈**：

| 第一个 HIGH 出现位置 | 瓶颈在 |
|-----------------------|--------|
| Source | 下游算子或网络（罕见） |
| 中间算子 | 下一个算子或反压传上来的 sink |
| Sink 上游 | JDBC sink → OceanBase |

#### 5.2.3 OceanBase 写入慢（最常见）

确认 sink 写入耗时：

```bash
curl -fsS "http://<jm-host>:8081/jobs/<jobId>/metrics?get=Sink__Sink:_ads_order_city_minute.currentSendTime" | jq
```

调整方向（按推荐顺序）：

1. **OB 侧治理**（首选）：见 [§6.2 OceanBase 写入慢](#62-oceanbase-写入慢)。索引、慢 SQL、扩容。
2. **JDBC sink 攒批参数**（在 SQL 中调整或下次提交时覆盖）：

   ```
   'sink.buffer-flush.max-rows' = '2000',     -- 默认 500
   'sink.buffer-flush.interval' = '5s',       -- 默认 2s
   'sink.max-retries'           = '5'
   ```

   改 `sql/<scenario>/sink_*.sql` 后，需要 savepoint 停作业 + 重提交。
3. **提升 sink 算子并行度**：作业整体并行度受 Kafka 分区数限制，但可以通过 keyBy 后增大下游算子并行度。**这是改 SQL 的工作**，需要走变更上线。
4. **临时缓解**：把 cp interval 从 60s 拉长到 120–180s，避免 cp 失败拖挂作业；配合扩容后再调回。

#### 5.2.4 算子内部慢

如果瓶颈不在 sink 而在中间算子（如 GROUP BY 状态规模大）：

```bash
# 看堆使用
curl -fsS "http://<jm-host>:8081/taskmanagers/<tmId>/metrics?get=Status.JVM.Memory.Heap.Used,Status.JVM.Memory.Heap.Max" | jq

# 看 GC
curl -fsS "http://<jm-host>:8081/taskmanagers/<tmId>/metrics?get=Status.JVM.GarbageCollector.G1_Old_Generation.Time" | jq
```

处理：

- 增大 TM 内存：`/opt/flink/conf/flink-conf.yaml` 把 `taskmanager.memory.process.size` 升到 4G/8G，按 [运维手册 §6.2](operations-manual.md#62-集群启停) 重启 TM（会触发作业 failover）。
- 排查是否有高基数 group by 列（例如把订单号当成了 group by）—— 改 SQL 后走 savepoint 升级。
- 状态后端默认 RocksDB，必要时调 `state.backend.rocksdb.*`。

### 5.3 ADS 表停止更新

#### 5.3.1 现象

```sql
SELECT MAX(stat_minute), MAX(update_time) FROM ads_order_city_minute;
-- 时间长时间不推进，例如已落后 30 分钟以上
```

#### 5.3.2 排查清单

按下面顺序排除：

##### ① 作业是否在跑

```bash
sudo -iu flink /opt/flink/bin/flink list
# 或
curl -fsS http://<jm-host>:8081/jobs/overview | jq
# 也可经 admin 透传：
curl -fsS http://<admin-host>:18080/api/admin/flink/jobs | jq
```

不是 RUNNING → 跳到 §5.1。

##### ② 上游有没有数据进来

```bash
# Source 算子的输入速率
curl -fsS "http://<jm-host>:8081/jobs/<jobId>" \
  | jq '.vertices[] | select(.name | startswith("Source")) | {name, metrics}'
```

`numRecordsInPerSecond` 长时间为 0：上游业务系统没发数据。先与上游确认，或检查 Kafka topic 当前位移：

```bash
kafka-consumer-groups.sh --bootstrap-server <bootstrap> \
  --describe --group flink-order-city-minute-agg
```

##### ③ Watermark 是否前进

watermark 是窗口触发的关键：

```bash
# 看每个 source 的 watermark
curl -fsS "http://<jm-host>:8081/jobs/<jobId>/vertices/<sourceVertexId>/watermarks" | jq
```

异常情况：

- `currentInputWatermark` 长时间不变，且小于当前墙上时间。
- 多个分区 watermark 差距很大（短板效应：全局 watermark = min(各分区)）。

常见原因 + 处理：

| 原因 | 处理 |
|------|------|
| 某个 Kafka 分区长期无数据 | 在 source DDL 加 `'scan.watermark.idle-timeout' = '1 min'`，让空闲分区不参与 watermark |
| 上游某些消息时间戳异常（超未来时间） | watermark 被异常时间戳推到未来；与上游修数据，重启作业 |
| 重启后从历史 offset 开始，watermark 大幅回退 | 等待回放追上；如不需要历史数据，下次提交把 source 改成 `'scan.startup.mode' = 'group-offsets'` |

##### ④ 窗口是否还没到触发条件

1 分钟滚动窗口需要 watermark **越过窗口右边界 + watermark 容忍延迟**（默认 10 秒）。
也就是说，09:01:00 窗口需要 watermark ≥ 09:02:10 才会触发。

如果 watermark 已经推进到合理位置但 ADS 还没数据，看下一项。

##### ⑤ JDBC sink 是否在攒批

默认 `sink.buffer-flush.interval = 2s`、`sink.buffer-flush.max-rows = 500`，
低峰期单窗口结果只有几行时，可能要等满 2 秒才刷出。看 sink 的输出速率：

```bash
curl -fsS "http://<jm-host>:8081/jobs/<jobId>" \
  | jq '.vertices[] | select(.name | contains("Sink")) | {name, metrics}'
```

`numRecordsOutPerSecond` 很低但 cp 正常 → 等几秒应有数据；若仍无，把 `sink.buffer-flush.interval` 调到 1s 重新发布。

##### ⑥ Checkpoint 是否持续失败

```bash
curl -fsS "http://<jm-host>:8081/jobs/<jobId>/checkpoints" | jq '.counts, .history[0]'
```

`counts.failed` 大于 0 且最近 cp `status != "COMPLETED"`：见 §5.4。

#### 5.3.3 快速恢复脚本

在排查间歇可以先把作业重启拉满数据（**仅当不依赖准确历史窗口**时）：

```bash
sudo -iu flink

# 1) 优雅停 + savepoint
/opt/flink/bin/flink stop \
  --savepointPath file:///data/flink/savepoints \
  <jobId>

# 2) 用 savepoint 恢复
/opt/flink/bin/flink run \
  -s file:///data/flink/savepoints/savepoint-<id>-<rand> \
  -c com.example.realtime.flink.OrderCityMinuteAggJob \
  /opt/realtime/realtime-flink-jobs-*.jar [args...]
```

### 5.4 Checkpoint 持续失败

#### 5.4.1 现象

```bash
curl -fsS "http://<jm-host>:8081/jobs/<jobId>/checkpoints" | jq '.counts'
# {
#   "completed": 12,
#   "failed":    8,         # 持续增长
#   "in_progress": 0,
#   "restored":  0
# }
```

或 Web UI Checkpoints Tab 红色失败堆积。

#### 5.4.2 排查思路

1. **下游慢导致 cp 超时**：参见 §5.2，先解决反压。
2. **cp 存储不可写**：

   ```bash
   # 路径权限
   sudo -u flink ls -ld /data/flink/checkpoints
   sudo -u flink touch /data/flink/checkpoints/.write-test && \
     sudo -u flink rm /data/flink/checkpoints/.write-test

   # 磁盘空间
   df -h /data/flink
   ```

3. **state 过大** + cp interval 太短 → cp 一直来不及完成。临时把 interval 调到 5 分钟：

   下次提交时加：

   ```bash
   --checkpoint.interval.ms 300000 --checkpoint.timeout.ms 600000
   ```

4. **重启次数耗尽**（`restart-strategy.fixed-delay.attempts` 用满）：作业进入终态 FAILED。
   - 临时方案：在 `/opt/flink/conf/flink-conf.yaml` 调大 `attempts` 或改 `failure-rate`，重启 JM 让 retained cp 还在时人工抢救。
   - 根因方案：解决导致频繁失败的根因后再恢复。

#### 5.4.3 兜底恢复

如果 cp 始终失败，必须 stop + 用最近一次成功 cp 拉起：

```bash
# 找最后一次成功的 chk
ls -lt /data/flink/checkpoints/<jobId>/chk-* | head -5

sudo -iu flink /opt/flink/bin/flink cancel <jobId>     # 必要时直接 cancel

sudo -iu flink /opt/flink/bin/flink run \
  -s file:///data/flink/checkpoints/<jobId>/chk-<lastGood> \
  -c com.example.realtime.flink.OrderCityMinuteAggJob \
  /opt/realtime/realtime-flink-jobs-*.jar [args...]
```



## 6. 通用问题

### 6.1 actuator 报错

`/actuator/health` 返回 503：

```json
{
  "status": "DOWN",
  "components": {
    "db": { "status": "DOWN", "details": { "error": "..." } },
    "kafka": { "status": "DOWN" }
  }
}
```

逐个组件看 `details`：

- `db DOWN`：见 §6.2。
- `kafka DOWN`：通常是 broker 短时不可达；持续不恢复需查 ACL / 网络。
- 如果只想观察服务存活而不被依赖拖挂，可以禁用对应 health indicator：

  ```yaml
  management.health.kafka.enabled: false
  ```

### 6.2 OceanBase 写入慢

迹象：Hikari 池满、堆 GC 频繁、消费 LAG 增长。

```sql
SHOW PROCESSLIST;                         -- 找长事务 / 阻塞
SELECT * FROM oceanbase.gv$ob_sql_audit
ORDER BY elapsed_time DESC LIMIT 20;      -- OB 4.x 慢 SQL
```

常见原因：

- 索引不命中（DBA 加索引）。
- 大量 `is_deleted=1` 导致回表 / scan 慢，建议加 `(is_deleted, ...)` 复合索引。
- `kafka_offset` 字段类型不匹配（应为 `BIGINT`），数据量大时慢。
- 并发过高把 OB 节点打满，临时降低 `listener.concurrency` + 联系 DBA 扩容。

### 6.3 OOM / GC 频繁

ingestion-service：

- 把 max-poll-records 调小（如 200）。
- 增大堆：`-Xms2g -Xmx4g`。
- 死信记录中超长消息体可能被反复加载到内存，`error_msg` 已限长 4000 字符；如发现 `message_body` 超长（TEXT 列），考虑只保留前 N 字节 + 关联原始 Kafka offset。

Flink：

- `taskmanager.memory.process.size` 升至 4G+。
- state 过大时排查是否有 group key 基数爆炸（例如把高基数列误用作 group by）。

### 6.4 时区 / 时间偏移

ODS 行 `event_time` 与上游不一致 1-8 小时：

- 检查应用机时区：`timedatectl`。
- 检查 OB 服务器时区。
- JSON 中的 `2026-05-17 10:01:10` 没带时区，按本机时区解析；上下游时区必须一致。

## 7. 应急预案速查

| 场景 | 立即动作 | 跟进 |
|------|----------|------|
| 上游格式坏掉 | `UPDATE realtime_topic_config SET enabled=0 ...` 暂停该 topic | 协调上游修复 + 重放 |
| OB 不可用 | Flink 会重启重试（受 `restart-strategy.fixed-delay`）；ingestion 可降并发 | 等 OB 恢复后恢复并发，处理积压死信 |
| 死信暴涨 | 看 `error_type` 聚类，必要时关该 topic | 修复 + replay；见 §4 |
| Flink 作业 FAILED | 优先 `flink run -s file:///data/flink/checkpoints/<jobId>/chk-<n> ...` 恢复 | 跑通后复盘 [§5.1](#51-flink-作业失败failed) |
| Flink 卡死 / cp 全失败 | savepoint 拿不到时 `flink cancel <jobId>` + 用最近成功 chk 重新 `run -s` | 复盘 state 兼容性、cp 存储；见 [§5.4](#54-checkpoint-持续失败) |
| Flink TaskManager 失联 | `systemctl restart flink-taskmanager`，等作业自动 failover | 容量不够时按 [运维手册 §6.5.1](operations-manual.md#651-扩容-taskmanager增加节点) 扩容 |
| Flink JobManager 宕机 | `systemctl restart flink-jobmanager`；从 retained chk 重提作业 | 关键作业评估上 HA |
| 应用机宕机 | systemd 自动拉起；多副本无影响 | 排查硬件 / 资源 |
| 对账持续失败 | `GET /api/admin/reconciliation/results?passed=0` 看差异分布；优先看是不是死信表里有未处理消息 | 死信修复后 `replay-tasks/{id}/reset` 续跑；见 [§7.A](#7a-对账持续失败) |

### 7.A 对账持续失败

`realtime_reconciliation_result` 中持续出现 `passed=0` 时，按以下顺序排查：

1. **看死信是否未清理**：
   ```sql
   SELECT topic, partition_id, COUNT(1)
   FROM   realtime_dead_letter
   WHERE  status IN ('NEW', 'FAILED')
     AND  create_time >= NOW() - INTERVAL 1 HOUR
   GROUP BY topic, partition_id;
   ```
   若有，先 [§4.4](#44-死信记录暴涨) 处理掉死信，再观察一轮对账。

2. **ODS_VS_UPSTREAM 差异为正**（上游 > ODS）：
   - ingestion 有 lag：参考 [§4.1](#41-消费滞后)。
   - 上游临时回滚 / 重发：差异会随时间窗口推移自然抹平。

3. **ADS_VS_ODS 条数差异**：
   - 检查作业是否 RUNNING：`flink list`。
   - 检查 `ads_*` 表是否有主键，sink 是否走 upsert。
   - 检查 watermark 容忍度是否过短，迟到数据被丢弃。

4. **ADS_VS_ODS 金额差异**：
   - 通常是 `DECIMAL` 精度差，可调高 `realtime.reconciliation.ads.amount-threshold`。
   - 也可能是上游消息 `amount` 字段为 null，再聚合时 `pay_amount=0`，需要 ODS 端过滤。


## 8. 报告模板

发生 P1/P2 故障后，3 天内提交事后报告：

```
- 时间线（发现 / 介入 / 缓解 / 恢复）
- 影响面（受影响系统 / 数据 / 业务）
- 根因（一句话）
- 修复动作
- 改进项（监控 / 流程 / 代码 / 文档）
```

让每次故障都让系统比之前更健壮。
