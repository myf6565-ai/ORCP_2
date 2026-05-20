# realtime-compute-platform

最小可生产可落地的实时计算系统骨架。基于 Spring Cloud + Kafka + Flink SQL +
OceanBase MySQL 模式构建，目标是「可运行、可部署、可排查、可扩展」。

> **第一次接手项目**：建议从 [`docs/README.md`](docs/README.md) 开始，按角色选阅
> 系统说明 / 架构图 / 开发指引 / 部署手册 / 运维手册 / 故障排查手册。

## 1. 项目简介

系统提供两条核心链路：

1. **Kafka → OceanBase ODS**：`realtime-ingestion-service` 通过单一分发型
   消费者监听 `ods.*` topic，按 `realtime_topic_config` 路由到对应的
   `AbstractOdsUpsertService` 子类，按业务主键 upsert。
2. **Kafka → Flink SQL → OceanBase ADS**：`realtime-flink-jobs` 通过 Flink SQL
   做多表关联和分钟级窗口聚合，结果通过 JDBC sink 按主键 upsert。SQL 按
   场景分目录、占位符外移，新增 ADS 场景无需改 Java。

`realtime-admin-service` 提供 topic 配置 / Flink job 配置 / Flink REST 转发等
管理接口，并内置：

- **统一作业管理**：通过 REST 接口启停 / 取消 Flink 作业，自动上传 jar、记录
  jobId，详见 [`docs/operations-manual.md` §6.6.6](docs/operations-manual.md#666-通过-admin-service-统一管理多场景作业)。
- **关键指标对账**：每 5 分钟自动跑 ODS vs 上游 / ADS vs ODS 对账，结果落
  `realtime_reconciliation_result`，详见 [`docs/operations-manual.md` §5.5](docs/operations-manual.md#55-关键指标对账)。
- **死信自动重放**：ingestion-service 内置 `ReplayWorker`，定时抢占
  `realtime_replay_task`，详见 [`docs/operations-manual.md` §5.4](docs/operations-manual.md#54-创建重放任务)。

## 2. 技术栈

| 组件             | 版本                  |
|------------------|-----------------------|
| JDK              | 1.8                   |
| Maven            | 3.6+                  |
| Spring Boot      | 2.7.18                |
| Spring Cloud     | 2021.0.9              |
| MyBatis Spring Boot Starter | 2.3.2     |
| Apache Flink     | 1.19.3                |
| Flink Kafka 连接器 | 3.3.0-1.19          |
| Flink JDBC 连接器 | 3.3.0-1.19           |
| OceanBase JDBC   | 2.4.15                |
| OceanBase Server | 4.x（MySQL 模式）     |

## 3. 模块说明

```
realtime-compute-platform/
├── realtime-common/             公共模型（CdcMessage / OpType / TopicConfig 等）、
│                                  JSON 工具、统一异常处理基类
├── realtime-ingestion-service/  Spring Boot：CDC 分发消费 -> ODS 同步 -> 死信 / 重放
├── realtime-admin-service/      Spring Boot：topic / job 配置查询、Flink REST 透传
├── realtime-flink-jobs/         Flink SQL 作业 + 通用入口 GenericSqlJob
└── realtime-deploy/             SQL 初始化脚本、启动脚本、Flink/docker 配置
```

## 4. 本地开发环境要求

- JDK 1.8、Maven 3.6+
- Docker（可选，用于本地起 Kafka/Flink）
- 任意可访问的 OceanBase MySQL 模式实例

## 5. 初始化数据库

```bash
mysql -h 127.0.0.1 -P 2881 -uroot -p < realtime-deploy/sql/001_init_ods.sql
mysql -h 127.0.0.1 -P 2881 -uroot -p < realtime-deploy/sql/002_init_ads.sql
mysql -h 127.0.0.1 -P 2881 -uroot -p < realtime-deploy/sql/003_init_meta.sql
mysql -h 127.0.0.1 -P 2881 -uroot -p < realtime-deploy/sql/004_init_dead_letter.sql
mysql -h 127.0.0.1 -P 2881 -uroot -p < realtime-deploy/sql/005_init_reconciliation.sql
```

并确保 `realtime_user` 账号对 `realtime_db` 有读写权限。

## 6. 创建 Kafka topic

```bash
docker exec -it realtime-kafka kafka-topics.sh \
  --bootstrap-server 127.0.0.1:9092 \
  --create --if-not-exists --partitions 3 --replication-factor 1 \
  --topic ods.order_info

docker exec -it realtime-kafka kafka-topics.sh \
  --bootstrap-server 127.0.0.1:9092 \
  --create --if-not-exists --partitions 3 --replication-factor 1 \
  --topic ods.user_info
```

## 7. 编译

```bash
mvn clean package -DskipTests
```

## 8. 启动 ingestion-service

```bash
java -jar realtime-ingestion-service/target/realtime-ingestion-service-1.0.0-SNAPSHOT.jar \
  --spring.profiles.active=dev
```

## 9. 启动 admin-service

```bash
java -jar realtime-admin-service/target/realtime-admin-service-1.0.0-SNAPSHOT.jar \
  --spring.profiles.active=dev
```

## 10. 提交 Flink Job

```bash
flink run -d \
  -c com.example.realtime.flink.OrderCityMinuteAggJob \
  realtime-flink-jobs/target/realtime-flink-jobs-1.0.0-SNAPSHOT.jar \
  --kafka.bootstrap 127.0.0.1:9092
```

任意以 `--key value` 形式追加的参数都会覆盖 jar 内 `job.properties` 的同名键。

## 11. 发送测试消息

```bash
docker exec -i realtime-kafka kafka-console-producer.sh \
  --bootstrap-server 127.0.0.1:9092 --topic ods.user_info <<'EOF'
{"table":"user_info","op":"c","ts_ms":1710000000000,"pk":{"user_id":"U001"},"after":{"user_id":"U001","user_name":"张三","city":"上海","user_level":"VIP","update_time":"2026-05-17 10:00:00"}}
EOF

docker exec -i realtime-kafka kafka-console-producer.sh \
  --bootstrap-server 127.0.0.1:9092 --topic ods.order_info <<'EOF'
{"table":"order_info","op":"c","ts_ms":1710000060000,"pk":{"order_id":"O10001"},"after":{"order_id":"O10001","user_id":"U001","goods_id":"G001","amount":128.50,"status":"PAYED","city":"上海","event_time":"2026-05-17 10:01:10","update_time":"2026-05-17 10:01:10"}}
EOF
```

## 12. 查询表

```sql
SELECT * FROM realtime_db.ods_order_info WHERE order_id = 'O10001';
SELECT * FROM realtime_db.ods_user_info  WHERE user_id  = 'U001';
SELECT * FROM realtime_db.ads_order_city_minute ORDER BY stat_minute DESC LIMIT 10;
```

## 13. 扩展操作手册

### 13.1 新增一张 ODS 表（典型工作量：约 20 分钟）

1. **建表**：在 `realtime-deploy/sql/001_init_ods.sql` 追加 DDL，注意主键和
   `kafka_topic / kafka_partition / kafka_offset / sync_time / is_deleted` 五个
   通用列。
2. **注册元数据**：在 `realtime-deploy/sql/003_init_meta.sql` 追加一条
   `INSERT IGNORE INTO realtime_topic_config (topic_name, table_name, pk_column)`，
   或直接在数据库中插入。注册表内存缓存默认每 60 秒刷新一次（见
   `realtime.topic-config.refresh-interval-ms`）。
3. **写 UpsertService**：在 ingestion-service 下新增一个继承
   `AbstractOdsUpsertService` 的 `@Service` 类，实现 5 个抽象方法（约 30 行）。
4. **创建 Kafka topic**：保持 `ods.<table_name>` 命名约定。

无需新增 Consumer / 修改 application.yml，分发消费者会自动拾取新路由。
关闭某张表的同步只需 `UPDATE realtime_topic_config SET enabled = 0 WHERE topic_name = ?`，
等待下一次刷新即可生效。

### 13.2 新增一个 ADS 场景（典型工作量：约 15 分钟）

1. **建结果表**：在 `realtime-deploy/sql/002_init_ads.sql` 追加 ADS 表 DDL，
   带主键以便 JDBC sink 走 upsert。
2. **写 SQL**：在 `realtime-flink-jobs/src/main/resources/sql/<场景名>/` 下放：
   - 一份或多份 `source_*.sql`（按字典序先于 sink/insert 执行）
   - 一份或多份 `sink_*.sql`
   - 一份或多份 `insert_*.sql`
   - 一份 `job.properties`（默认参数）

   连接信息一律使用 `${...}` 占位符，由命令行参数或 `job.properties` 注入。
3. **提交作业**：使用通用入口直接运行，无需写 Java：
   ```bash
   flink run -d \
     -c com.example.realtime.flink.GenericSqlJob \
     realtime-flink-jobs.jar \
     --sql-dir sql/<场景名> \
     --kafka.bootstrap kafka1:9092 \
     --jdbc.url 'jdbc:oceanbase://...'
   ```
4. **可选**：在 `realtime_job_config` 中登记，方便 admin 接口管理。

如果想保留显式主类名（例如让 Flink Web UI / `realtime_job_config` 直接指向
特定作业），可参考 `OrderCityMinuteAggJob` 写一个 5 行的薄包装。

通过 admin-service 统一启停（替代 `flink run`）：在
`realtime_job_config` 登记一行后，调用以下接口即可，详见
[`docs/operations-manual.md` §6.6.6](docs/operations-manual.md#666-通过-admin-service-统一管理多场景作业)。

```bash
# 启动一个已注册作业
curl -X POST http://<admin>:18080/api/admin/flink/jobs/order_city_minute_agg/start
# 触发 savepoint 后停止
curl -X POST http://<admin>:18080/api/admin/flink/jobs/order_city_minute_agg/stop
# 查元数据 + Flink 实时状态合并视图
curl http://<admin>:18080/api/admin/flink/jobs/runtime
```

### 13.3 多 ODS 表关联聚合的 ADS 场景（典型工作量：1–2 小时）

当业务需要把多张 ODS 表实时关联（订单 × 用户 × 商品维度）后再聚合时，
开发流程见
[`docs/developer-guide.md` §7](docs/developer-guide.md#7-扩展操作-3多-ods-表关联聚合的-ads-场景)，
该章节给出一个完整可直接套用的样例：

- 多张 source 表（事件流 + 维度流）
- `interval JOIN`（限定区间，避免 state 无限增长）
- `FOR SYSTEM_TIME AS OF` lookup join（`upsert-kafka` 维表 / JDBC 维表两种实现）
- 多列 GROUP BY 与主键 upsert
- 9 步端到端开发 + 6 个常见踩坑提醒

整体与 §13.2 相同的「SQL 文件 + `GenericSqlJob` 提交」套路，无需写 Java。

## 14. 配置项速查

| 配置项 | 服务 | 说明 |
|--------|------|------|
| `realtime.consumer.topic-pattern` | ingestion | 监听的 Kafka topic 正则，默认 `ods\..*` |
| `realtime.consumer.retry.attempts` | ingestion | 单条消息处理失败的重试次数，默认 0（直接死信） |
| `realtime.consumer.retry.interval-ms` | ingestion | 重试间隔，默认 1000 |
| `realtime.topic-config.refresh-interval-ms` | ingestion | topic 配置缓存刷新间隔，默认 60000 |
| `realtime.replay.enabled` | ingestion | 死信自动重放 worker 总开关，默认 true |
| `realtime.replay.poll-interval-ms` | ingestion | worker 调度间隔（毫秒），默认 30000 |
| `realtime.replay.batch-size` | ingestion | 单次调度抢占的任务数，默认 5 |
| `realtime.replay.max-attempts` | ingestion | 任务最大尝试次数，超过后保持 FAILED，默认 3 |
| `flink.rest-url` | admin | Flink REST API 地址 |
| `spring.kafka.bootstrap-servers` | admin | 对账 worker 通过 Kafka AdminClient 查 offset |
| `realtime.reconciliation.worker.enabled` | admin | 对账 worker 总开关，默认 true |
| `realtime.reconciliation.worker.fixed-delay-ms` | admin | 对账调度间隔（毫秒），默认 300000 |
| `realtime.reconciliation.worker.window-minutes` | admin | 每次对账的时间窗口长度，默认 5 |
| `realtime.reconciliation.worker.delay-minutes` | admin | 时间窗口后退的分钟数，默认 2 |
| `realtime.reconciliation.worker.ods-tables` | admin | 参与 ODS 对账的表清单（逗号分隔） |
| `realtime.reconciliation.worker.ads-tables` | admin | 参与 ADS 对账的表清单（逗号分隔） |
| `realtime.reconciliation.ods.count-threshold` | admin | ODS 对账允许的差异条数，默认 0 |
| `realtime.reconciliation.ads.count-threshold` | admin | ADS 对账允许的差异条数，默认 0 |
| `realtime.reconciliation.ads.amount-threshold` | admin | ADS 对账允许的金额差，默认 0.01 |
| `--sql-dir` | flink jobs | `GenericSqlJob` 必须的 SQL 目录参数 |

## 15. 常见问题排查

- **Kafka 无法连接**：确认 `spring.kafka.bootstrap-servers` 与监听地址一致。
- **topic 配置没生效**：等待 `refresh-interval-ms` 间隔或重启服务；用
  `GET /api/admin/topics` 确认 `enabled=1`。
- **死信表持续增长**：通过 `GET /api/ingestion/dead-letters?status=NEW` 查看
  错误，修复后 `ReplayWorker` 会自动消化（也可 `POST /api/ingestion/replay-tasks`
  指定区间手动重放）。
- **聚合结果重复**：检查 ADS 表是否带主键；JDBC sink 仅在主键存在时执行 upsert。
- **生产 profile 启动失败**：检查环境变量 `DB_URL` / `DB_USERNAME` /
  `DB_PASSWORD` / `KAFKA_BOOTSTRAP` / `FLINK_REST_URL` 是否已注入。
- **对账持续失败**：先看 `realtime_dead_letter` 是否有 NEW；再用
  `GET /api/admin/reconciliation/results?passed=0` 看差异分布。
- **admin 启停 Flink 作业失败**：确认 `realtime_job_config.jar_path` 在 admin
  应用机本地存在；如需绕过 admin 操作过 Flink，记得 `UPDATE realtime_job_config
  SET last_job_id = ...` 修复元数据。

## 16. 相关文档

- 文档总览：[`docs/README.md`](docs/README.md)
- 系统说明：[`docs/system-overview.md`](docs/system-overview.md)
- 逻辑架构图：[`docs/architecture.md`](docs/architecture.md)
- 数据流图：[`docs/data-flow.md`](docs/data-flow.md)
- 开发指引：[`docs/developer-guide.md`](docs/developer-guide.md)
- 部署手册：[`docs/deployment-guide.md`](docs/deployment-guide.md)
- 运维手册：[`docs/operations-manual.md`](docs/operations-manual.md)
- 故障排查手册：[`docs/troubleshooting.md`](docs/troubleshooting.md)
- 实施总规范：`../ORCP_IMPLEMENTATION.md`
- 给 AI 协作者的硬约束：`AGENTS.md`
- 部署细节（脚本与 SQL 说明）：`realtime-deploy/README_DEPLOY.md`
