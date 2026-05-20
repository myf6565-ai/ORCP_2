# 基于 Spring Cloud + Kafka + Flink + OceanBase 的最小可生产实时计算系统开发方案

## 1. 项目目标

请基于 Java 1.8、Spring Cloud、Kafka、Flink SQL、OceanBase MySQL 模式，实现一个“最小可生产可落地”的实时计算系统。

系统主要目标：

1. 从外部 Kafka 队列消费上游发布的表主题数据。
2. 将 Kafka 中的表级变更消息同步更新到本地 OceanBase ODS 表。
3. 使用 Flink SQL 消费 Kafka topic，完成多表关联、窗口聚合。
4. 将 Flink SQL 聚合结果落库到 OceanBase MySQL 模式的 ADS 结果表。
5. 提供基础的生产能力，包括配置化、幂等写入、死信记录、手动补偿、日志、健康检查和基础监控接口。

本项目不追求一次性建设完整实时数仓平台，而是优先实现一条可运行、可部署、可排查、可扩展的生产级最小链路。

---

## 2. 技术版本要求

### 2.1 基础版本

| 组件 | 推荐版本 |
|---|---|
| JDK | 1.8 |
| Maven | 3.6+ |
| Spring Boot | 2.7.18 |
| Spring Cloud | 2021.0.9 |
| Apache Flink | 1.19.3 |
| Flink Kafka Connector | 3.3.0-1.19 |
| Flink JDBC Connector | 3.3.0-1.19 |
| Kafka Client | 与 Spring Boot 2.7.x 兼容版本 |
| OceanBase Connector/J | 2.4.15 或兼容版本 |
| 数据库 | OceanBase 4.x MySQL 模式 |

### 2.2 版本边界说明

1. 因为要求使用 JDK 1.8，所以 Spring Boot 不使用 3.x。
2. Spring Boot 固定使用 2.7.18。
3. Spring Cloud 使用 2021.0.9。
4. Flink 使用 1.19.x，但后续应预留升级到 Java 11/17 的空间。
5. OceanBase 以 MySQL 模式使用，SQL 语法尽量保持 MySQL 兼容。

---

## 3. 总体架构

```text
上游业务系统
    |
    | 发布表级变更消息
    v
Kafka Topic
    |
    |------------------------------|
    |                              |
    v                              v
Spring Cloud ingestion-service     Flink SQL Job
消费 Kafka 并同步 ODS 表             多表关联、窗口聚合、指标计算
    |                              |
    v                              v
OceanBase ODS/DIM 表               OceanBase ADS 结果表
    |
    v
admin-service 管理配置、死信、重放、健康检查
```

### 3.1 核心链路

系统包含两条主链路：

#### 链路一：Kafka 到 OceanBase ODS

```text
Kafka topic -> Spring Kafka Consumer -> 解析 CDC 消息 -> upsert/delete -> OceanBase ODS 表
```

用途：

1. 保存本地业务表镜像。
2. 便于数据核对。
3. 便于问题补偿。
4. 便于后续维表查询或离线排查。

#### 链路二：Kafka 到 Flink SQL 到 OceanBase ADS

```text
Kafka topic -> Flink SQL Source Table -> Join/Aggregation -> JDBC Sink -> OceanBase ADS 表
```

用途：

1. 实时多表关联。
2. 实时窗口聚合。
3. 实时指标结果落库。
4. 对外提供查询结果。

---

## 4. Maven 工程结构

请创建如下 Maven 多模块工程：

```text
realtime-compute-platform/
├── pom.xml
├── realtime-common/
│   ├── pom.xml
│   └── src/main/java/com/example/realtime/common/
│       ├── model/
│       │   ├── CdcMessage.java
│       │   ├── KafkaMeta.java
│       │   ├── Result.java
│       │   └── ErrorCode.java
│       ├── json/
│       │   └── JsonUtils.java
│       ├── exception/
│       │   ├── BizException.java
│       │   └── ErrorCodeException.java
│       └── util/
│           ├── DateTimeUtils.java
│           └── StringUtils.java
│
├── realtime-ingestion-service/
│   ├── pom.xml
│   └── src/main/
│       ├── java/com/example/realtime/ingestion/
│       │   ├── IngestionApplication.java
│       │   ├── config/
│       │   │   ├── KafkaConsumerConfig.java
│       │   │   └── DataSourceConfig.java
│       │   ├── consumer/
│       │   │   ├── OrderTopicConsumer.java
│       │   │   └── UserTopicConsumer.java
│       │   ├── service/
│       │   │   ├── CdcApplyService.java
│       │   │   ├── OrderUpsertService.java
│       │   │   ├── UserUpsertService.java
│       │   │   ├── DeadLetterService.java
│       │   │   └── ReplayService.java
│       │   ├── repository/
│       │   │   ├── OdsOrderRepository.java
│       │   │   ├── OdsUserRepository.java
│       │   │   └── DeadLetterRepository.java
│       │   └── controller/
│       │       ├── HealthController.java
│       │       ├── DeadLetterController.java
│       │       └── ReplayController.java
│       └── resources/
│           ├── application.yml
│           ├── application-dev.yml
│           └── application-prod.yml
│
├── realtime-admin-service/
│   ├── pom.xml
│   └── src/main/
│       ├── java/com/example/realtime/admin/
│       │   ├── AdminApplication.java
│       │   ├── controller/
│       │   │   ├── TopicConfigController.java
│       │   │   ├── JobConfigController.java
│       │   │   ├── FlinkJobController.java
│       │   │   └── HealthController.java
│       │   ├── service/
│       │   │   ├── TopicConfigService.java
│       │   │   ├── JobConfigService.java
│       │   │   └── FlinkJobService.java
│       │   └── repository/
│       │       ├── TopicConfigRepository.java
│       │       └── JobConfigRepository.java
│       └── resources/
│           ├── application.yml
│           ├── application-dev.yml
│           └── application-prod.yml
│
├── realtime-flink-jobs/
│   ├── pom.xml
│   └── src/main/
│       ├── java/com/example/realtime/flink/
│       │   ├── OrderCityMinuteAggJob.java
│       │   ├── FlinkSqlExecutor.java
│       │   └── udf/
│       │       └── SafeDecimalUdf.java
│       └── resources/
│           └── sql/
│               ├── source_order_info.sql
│               ├── source_user_info.sql
│               ├── sink_order_city_minute.sql
│               └── insert_order_city_minute.sql
│
├── realtime-deploy/
│   ├── docker-compose.yml
│   ├── sql/
│   │   ├── 001_init_ods.sql
│   │   ├── 002_init_ads.sql
│   │   ├── 003_init_meta.sql
│   │   └── 004_init_dead_letter.sql
│   ├── flink/
│   │   └── flink-conf.yaml
│   ├── scripts/
│   │   ├── build.sh
│   │   ├── start-ingestion.sh
│   │   ├── start-admin.sh
│   │   ├── submit-flink-job.sh
│   │   └── stop-flink-job.sh
│   └── README_DEPLOY.md
│
├── README.md
└── AGENTS.md
```

---

## 5. 模块职责

### 5.1 realtime-common

公共模块，提供：

1. CDC 消息模型。
2. Kafka 元数据模型。
3. 通用响应对象。
4. JSON 工具。
5. 异常定义。
6. 时间处理工具。

### 5.2 realtime-ingestion-service

负责 Kafka 到 OceanBase ODS 的同步。

必须实现：

1. Spring Boot 启动类。
2. Kafka Consumer。
3. CDC 消息解析。
4. 根据 op 类型执行 upsert/delete。
5. 手动提交 offset。
6. 死信表记录。
7. 重放接口。
8. 健康检查接口。

### 5.3 realtime-admin-service

负责系统管理。

最小版本实现：

1. topic 配置查询。
2. job 配置查询。
3. Flink job 状态接口占位。
4. 健康检查接口。
5. 后续可扩展为 Flink REST API 管理。

### 5.4 realtime-flink-jobs

负责实时计算作业。

必须实现：

1. Flink SQL Job 主类。
2. Kafka source table DDL。
3. JDBC sink table DDL。
4. 多表 join。
5. 1 分钟窗口聚合。
6. OceanBase ADS 表 upsert 写入。

### 5.5 realtime-deploy

负责部署相关内容。

必须实现：

1. 初始化 SQL。
2. Flink 配置。
3. Spring Boot 服务启动脚本。
4. Flink job 提交脚本。
5. 最小 docker-compose 示例。

---

## 6. Kafka 消息格式

### 6.1 标准 CDC 消息格式

所有上游 topic 消息统一使用如下 JSON 格式：

```json
{
  "table": "order_info",
  "op": "u",
  "ts_ms": 1710000000000,
  "pk": {
    "order_id": "O10001"
  },
  "before": {
    "order_id": "O10001",
    "amount": 98.00,
    "status": "NEW"
  },
  "after": {
    "order_id": "O10001",
    "user_id": "U001",
    "amount": 128.50,
    "status": "PAYED",
    "city": "上海",
    "event_time": "2026-05-17 10:20:00",
    "update_time": "2026-05-17 10:20:00"
  }
}
```

### 6.2 op 类型说明

| op | 含义 | ODS 处理方式 |
|---|---|---|
| c | insert | upsert |
| u | update | upsert |
| d | delete | 优先逻辑删除 |
| r | snapshot/read | upsert |

### 6.3 Kafka topic 命名

```text
ods.order_info
ods.user_info
```

后续新增表时按如下规范：

```text
ods.{table_name}
```

---

## 7. 数据库设计

### 7.1 ODS 订单表

```sql
CREATE TABLE IF NOT EXISTS ods_order_info (
    order_id        VARCHAR(64) NOT NULL,
    user_id         VARCHAR(64),
    amount          DECIMAL(18,2),
    status          VARCHAR(32),
    city            VARCHAR(64),
    event_time      DATETIME,
    update_time     DATETIME,
    is_deleted      TINYINT DEFAULT 0,
    kafka_topic     VARCHAR(128),
    kafka_partition INT,
    kafka_offset    BIGINT,
    sync_time       DATETIME DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (order_id)
);
```

### 7.2 ODS 用户表

```sql
CREATE TABLE IF NOT EXISTS ods_user_info (
    user_id       VARCHAR(64) NOT NULL,
    user_name     VARCHAR(128),
    city          VARCHAR(64),
    user_level    VARCHAR(32),
    update_time   DATETIME,
    is_deleted    TINYINT DEFAULT 0,
    kafka_topic   VARCHAR(128),
    kafka_partition INT,
    kafka_offset  BIGINT,
    sync_time     DATETIME DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (user_id)
);
```

### 7.3 ADS 城市分钟级订单指标表

```sql
CREATE TABLE IF NOT EXISTS ads_order_city_minute (
    stat_minute      DATETIME NOT NULL,
    city             VARCHAR(64) NOT NULL,
    order_count      BIGINT,
    pay_order_count  BIGINT,
    pay_amount       DECIMAL(18,2),
    update_time      DATETIME DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (stat_minute, city)
);
```

### 7.4 死信表

```sql
CREATE TABLE IF NOT EXISTS realtime_dead_letter (
    id              BIGINT AUTO_INCREMENT PRIMARY KEY,
    topic           VARCHAR(128),
    partition_id    INT,
    offset_id       BIGINT,
    message_key     VARCHAR(512),
    message_body    TEXT,
    error_type      VARCHAR(128),
    error_msg       TEXT,
    status          VARCHAR(32) DEFAULT 'NEW',
    create_time     DATETIME DEFAULT CURRENT_TIMESTAMP,
    update_time     DATETIME DEFAULT CURRENT_TIMESTAMP
);
```

### 7.5 重放任务表

```sql
CREATE TABLE IF NOT EXISTS realtime_replay_task (
    id              BIGINT AUTO_INCREMENT PRIMARY KEY,
    topic           VARCHAR(128) NOT NULL,
    partition_id    INT NOT NULL,
    start_offset    BIGINT NOT NULL,
    end_offset      BIGINT NOT NULL,
    status          VARCHAR(32) DEFAULT 'NEW',
    error_msg       TEXT,
    create_time     DATETIME DEFAULT CURRENT_TIMESTAMP,
    update_time     DATETIME DEFAULT CURRENT_TIMESTAMP
);
```

### 7.6 topic 配置表

```sql
CREATE TABLE IF NOT EXISTS realtime_topic_config (
    id              BIGINT AUTO_INCREMENT PRIMARY KEY,
    topic_name      VARCHAR(128) NOT NULL,
    table_name      VARCHAR(128) NOT NULL,
    pk_column       VARCHAR(128) NOT NULL,
    enabled         TINYINT DEFAULT 1,
    create_time     DATETIME DEFAULT CURRENT_TIMESTAMP,
    update_time     DATETIME DEFAULT CURRENT_TIMESTAMP,
    UNIQUE KEY uk_topic_name (topic_name)
);
```

### 7.7 Flink job 配置表

```sql
CREATE TABLE IF NOT EXISTS realtime_job_config (
    id              BIGINT AUTO_INCREMENT PRIMARY KEY,
    job_name        VARCHAR(128) NOT NULL,
    job_class       VARCHAR(256) NOT NULL,
    jar_path        VARCHAR(512),
    enabled         TINYINT DEFAULT 1,
    create_time     DATETIME DEFAULT CURRENT_TIMESTAMP,
    update_time     DATETIME DEFAULT CURRENT_TIMESTAMP,
    UNIQUE KEY uk_job_name (job_name)
);
```

---

## 8. Spring Boot 配置

### 8.1 ingestion-service application.yml

```yaml
server:
  port: 18081

spring:
  application:
    name: realtime-ingestion-service

  datasource:
    driver-class-name: com.oceanbase.jdbc.Driver
    url: jdbc:oceanbase://127.0.0.1:2881/realtime_db?useUnicode=true&characterEncoding=utf8&rewriteBatchedStatements=true
    username: realtime_user
    password: realtime_pwd
    hikari:
      maximum-pool-size: 20
      minimum-idle: 5
      connection-timeout: 30000
      idle-timeout: 600000
      max-lifetime: 1800000

  kafka:
    bootstrap-servers: 127.0.0.1:9092
    consumer:
      group-id: realtime-ingestion-group
      enable-auto-commit: false
      auto-offset-reset: earliest
      max-poll-records: 500
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      properties:
        isolation.level: read_committed
    listener:
      ack-mode: manual_immediate
      concurrency: 3

management:
  endpoints:
    web:
      exposure:
        include: health,info,metrics,prometheus

realtime:
  topics:
    order: ods.order_info
    user: ods.user_info
```

### 8.2 admin-service application.yml

```yaml
server:
  port: 18080

spring:
  application:
    name: realtime-admin-service

  datasource:
    driver-class-name: com.oceanbase.jdbc.Driver
    url: jdbc:oceanbase://127.0.0.1:2881/realtime_db?useUnicode=true&characterEncoding=utf8
    username: realtime_user
    password: realtime_pwd

management:
  endpoints:
    web:
      exposure:
        include: health,info,metrics,prometheus

flink:
  rest-url: http://127.0.0.1:8081
```

---

## 9. Java 核心模型

### 9.1 CdcMessage

```java
package com.example.realtime.common.model;

import java.util.Map;

public class CdcMessage<T> {

    private String table;
    private String op;
    private Long tsMs;
    private Map<String, Object> pk;
    private T before;
    private T after;

    public String getTable() { return table; }
    public void setTable(String table) { this.table = table; }

    public String getOp() { return op; }
    public void setOp(String op) { this.op = op; }

    public Long getTsMs() { return tsMs; }
    public void setTsMs(Long tsMs) { this.tsMs = tsMs; }

    public Map<String, Object> getPk() { return pk; }
    public void setPk(Map<String, Object> pk) { this.pk = pk; }

    public T getBefore() { return before; }
    public void setBefore(T before) { this.before = before; }

    public T getAfter() { return after; }
    public void setAfter(T after) { this.after = after; }
}
```

### 9.2 Result

```java
package com.example.realtime.common.model;

public class Result<T> {

    private boolean success;
    private String code;
    private String message;
    private T data;

    public static <T> Result<T> ok(T data) {
        Result<T> result = new Result<T>();
        result.setSuccess(true);
        result.setCode("0");
        result.setMessage("success");
        result.setData(data);
        return result;
    }

    public static <T> Result<T> fail(String code, String message) {
        Result<T> result = new Result<T>();
        result.setSuccess(false);
        result.setCode(code);
        result.setMessage(message);
        return result;
    }

    public boolean isSuccess() { return success; }
    public void setSuccess(boolean success) { this.success = success; }
    public String getCode() { return code; }
    public void setCode(String code) { this.code = code; }
    public String getMessage() { return message; }
    public void setMessage(String message) { this.message = message; }
    public T getData() { return data; }
    public void setData(T data) { this.data = data; }
}
```

---

## 10. ingestion-service 实现要求

### 10.1 启动类

```java
package com.example.realtime.ingestion;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication(scanBasePackages = "com.example.realtime")
public class IngestionApplication {

    public static void main(String[] args) {
        SpringApplication.run(IngestionApplication.class, args);
    }
}
```

### 10.2 OrderTopicConsumer

要求：

1. 使用 `@KafkaListener` 监听 `ods.order_info`。
2. 关闭自动提交 offset。
3. 成功写入 OceanBase 后手动 ack。
4. 失败时记录死信。
5. 可配置是否失败后继续提交 offset。
6. 默认策略：记录死信后提交 offset，避免单条脏数据阻塞整个分区。

```java
@Component
public class OrderTopicConsumer {

    private final ObjectMapper objectMapper;
    private final OrderUpsertService orderUpsertService;
    private final DeadLetterService deadLetterService;

    public OrderTopicConsumer(ObjectMapper objectMapper,
                              OrderUpsertService orderUpsertService,
                              DeadLetterService deadLetterService) {
        this.objectMapper = objectMapper;
        this.orderUpsertService = orderUpsertService;
        this.deadLetterService = deadLetterService;
    }

    @KafkaListener(topics = "${realtime.topics.order}")
    public void consume(ConsumerRecord<String, String> record, Acknowledgment ack) {
        try {
            CdcMessage<Map<String, Object>> msg = objectMapper.readValue(
                    record.value(),
                    new TypeReference<CdcMessage<Map<String, Object>>>() {}
            );

            orderUpsertService.apply(msg, record);
            ack.acknowledge();
        } catch (Exception ex) {
            deadLetterService.save(record, ex);
            ack.acknowledge();
        }
    }
}
```

### 10.3 OrderUpsertService

要求：

1. `op=c/u/r` 执行 upsert。
2. `op=d` 执行逻辑删除。
3. 每次写入记录 topic、partition、offset。
4. 使用 `ON DUPLICATE KEY UPDATE` 保证幂等。

```java
@Service
public class OrderUpsertService {

    private final JdbcTemplate jdbcTemplate;

    public OrderUpsertService(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    public void apply(CdcMessage<Map<String, Object>> msg,
                      ConsumerRecord<String, String> record) {
        if (msg == null || msg.getOp() == null) {
            throw new IllegalArgumentException("invalid cdc message");
        }

        String op = msg.getOp().toLowerCase();

        if ("d".equals(op)) {
            logicalDelete(msg, record);
        } else if ("c".equals(op) || "u".equals(op) || "r".equals(op)) {
            upsert(msg, record);
        } else {
            throw new IllegalArgumentException("unsupported op: " + msg.getOp());
        }
    }

    private void upsert(CdcMessage<Map<String, Object>> msg,
                        ConsumerRecord<String, String> record) {
        Map<String, Object> after = msg.getAfter();
        if (after == null) {
            throw new IllegalArgumentException("after data is null");
        }

        String sql =
                "INSERT INTO ods_order_info " +
                "(order_id, user_id, amount, status, city, event_time, update_time, " +
                " is_deleted, kafka_topic, kafka_partition, kafka_offset, sync_time) " +
                "VALUES (?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?, NOW()) " +
                "ON DUPLICATE KEY UPDATE " +
                " user_id = VALUES(user_id), " +
                " amount = VALUES(amount), " +
                " status = VALUES(status), " +
                " city = VALUES(city), " +
                " event_time = VALUES(event_time), " +
                " update_time = VALUES(update_time), " +
                " is_deleted = 0, " +
                " kafka_topic = VALUES(kafka_topic), " +
                " kafka_partition = VALUES(kafka_partition), " +
                " kafka_offset = VALUES(kafka_offset), " +
                " sync_time = NOW()";

        jdbcTemplate.update(sql,
                after.get("order_id"),
                after.get("user_id"),
                after.get("amount"),
                after.get("status"),
                after.get("city"),
                after.get("event_time"),
                after.get("update_time"),
                record.topic(),
                record.partition(),
                record.offset());
    }

    private void logicalDelete(CdcMessage<Map<String, Object>> msg,
                               ConsumerRecord<String, String> record) {
        Object orderId = null;

        if (msg.getPk() != null) {
            orderId = msg.getPk().get("order_id");
        }

        if (orderId == null && msg.getBefore() instanceof Map) {
            orderId = ((Map<?, ?>) msg.getBefore()).get("order_id");
        }

        if (orderId == null) {
            throw new IllegalArgumentException("delete message missing order_id");
        }

        String sql =
                "UPDATE ods_order_info " +
                "SET is_deleted = 1, kafka_topic = ?, kafka_partition = ?, kafka_offset = ?, sync_time = NOW() " +
                "WHERE order_id = ?";

        jdbcTemplate.update(sql,
                record.topic(),
                record.partition(),
                record.offset(),
                orderId);
    }
}
```

### 10.4 DeadLetterService

要求：

1. 记录失败消息。
2. 保存 topic、partition、offset、key、body、异常类型、异常信息。
3. 供后续人工排查和重放。

```java
@Service
public class DeadLetterService {

    private final JdbcTemplate jdbcTemplate;

    public DeadLetterService(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    public void save(ConsumerRecord<String, String> record, Exception ex) {
        String sql =
                "INSERT INTO realtime_dead_letter " +
                "(topic, partition_id, offset_id, message_key, message_body, error_type, error_msg, status, create_time, update_time) " +
                "VALUES (?, ?, ?, ?, ?, ?, ?, 'NEW', NOW(), NOW())";

        jdbcTemplate.update(sql,
                record.topic(),
                record.partition(),
                record.offset(),
                record.key(),
                record.value(),
                ex.getClass().getName(),
                ex.getMessage());
    }
}
```

---

## 11. admin-service 接口要求

### 11.1 健康检查

```http
GET /api/admin/health
```

返回：

```json
{
  "success": true,
  "code": "0",
  "message": "success",
  "data": {
    "status": "UP"
  }
}
```

### 11.2 topic 配置查询

```http
GET /api/admin/topics
```

返回 `realtime_topic_config` 表中的 topic 配置。

### 11.3 job 配置查询

```http
GET /api/admin/jobs
```

返回 `realtime_job_config` 表中的 Flink job 配置。

### 11.4 Flink job 状态查询

```http
GET /api/admin/flink/jobs
```

最小版本可以通过 Flink REST API 查询 `/jobs`。

如果暂时不接入 Flink REST API，可以先返回配置表中的 job 信息，并在代码中预留 `FlinkJobService`。

---

## 12. Flink SQL 作业实现

### 12.1 Flink Job 主类

实现类：

```text
com.example.realtime.flink.OrderCityMinuteAggJob
```

职责：

1. 初始化 Flink streaming 环境。
2. 开启 checkpoint。
3. 创建 Kafka source table。
4. 创建 JDBC sink table。
5. 执行 insert sql。

### 12.2 OrderCityMinuteAggJob 示例

```java
package com.example.realtime.flink;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

public class OrderCityMinuteAggJob {

    public static void main(String[] args) {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        env.enableCheckpointing(60000L);
        env.getCheckpointConfig().setCheckpointTimeout(300000L);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(30000L);

        EnvironmentSettings settings = EnvironmentSettings
                .newInstance()
                .inStreamingMode()
                .build();

        StreamTableEnvironment tableEnv = StreamTableEnvironment.create(env, settings);

        tableEnv.executeSql(loadSql("sql/source_order_info.sql"));
        tableEnv.executeSql(loadSql("sql/source_user_info.sql"));
        tableEnv.executeSql(loadSql("sql/sink_order_city_minute.sql"));
        tableEnv.executeSql(loadSql("sql/insert_order_city_minute.sql"));
    }

    private static String loadSql(String path) {
        try {
            java.io.InputStream inputStream =
                    OrderCityMinuteAggJob.class.getClassLoader().getResourceAsStream(path);
            if (inputStream == null) {
                throw new IllegalArgumentException("sql file not found: " + path);
            }

            java.util.Scanner scanner = new java.util.Scanner(inputStream, "UTF-8").useDelimiter("\\A");
            return scanner.hasNext() ? scanner.next() : "";
        } catch (Exception e) {
            throw new RuntimeException("load sql failed: " + path, e);
        }
    }
}
```

### 12.3 source_order_info.sql

```sql
CREATE TABLE kafka_order_info (
    order_id STRING,
    user_id STRING,
    amount DECIMAL(18,2),
    status STRING,
    city STRING,
    event_time TIMESTAMP(3),
    update_time TIMESTAMP(3),
    kafka_ts TIMESTAMP_LTZ(3) METADATA FROM 'timestamp',
    WATERMARK FOR event_time AS event_time - INTERVAL '10' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'ods.order_info',
    'properties.bootstrap.servers' = '127.0.0.1:9092',
    'properties.group.id' = 'flink-order-city-minute-agg',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json',
    'json.ignore-parse-errors' = 'true'
);
```

### 12.4 source_user_info.sql

```sql
CREATE TABLE kafka_user_info (
    user_id STRING,
    user_name STRING,
    city STRING,
    user_level STRING,
    update_time TIMESTAMP(3)
) WITH (
    'connector' = 'kafka',
    'topic' = 'ods.user_info',
    'properties.bootstrap.servers' = '127.0.0.1:9092',
    'properties.group.id' = 'flink-user-info-source',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json',
    'json.ignore-parse-errors' = 'true'
);
```

### 12.5 sink_order_city_minute.sql

```sql
CREATE TABLE ads_order_city_minute (
    stat_minute TIMESTAMP(3),
    city STRING,
    order_count BIGINT,
    pay_order_count BIGINT,
    pay_amount DECIMAL(18,2),
    update_time TIMESTAMP(3),
    PRIMARY KEY (stat_minute, city) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:oceanbase://127.0.0.1:2881/realtime_db?useUnicode=true&characterEncoding=utf8&rewriteBatchedStatements=true',
    'table-name' = 'ads_order_city_minute',
    'username' = 'realtime_user',
    'password' = 'realtime_pwd',
    'driver' = 'com.oceanbase.jdbc.Driver',
    'sink.buffer-flush.max-rows' = '500',
    'sink.buffer-flush.interval' = '2s',
    'sink.max-retries' = '3'
);
```

### 12.6 insert_order_city_minute.sql

```sql
INSERT INTO ads_order_city_minute
SELECT
    TUMBLE_START(o.event_time, INTERVAL '1' MINUTE) AS stat_minute,
    COALESCE(u.city, o.city) AS city,
    COUNT(*) AS order_count,
    SUM(CASE WHEN o.status = 'PAYED' THEN 1 ELSE 0 END) AS pay_order_count,
    SUM(CASE WHEN o.status = 'PAYED' THEN o.amount ELSE CAST(0 AS DECIMAL(18,2)) END) AS pay_amount,
    CURRENT_TIMESTAMP AS update_time
FROM kafka_order_info o
LEFT JOIN kafka_user_info u
    ON o.user_id = u.user_id
GROUP BY
    TUMBLE(o.event_time, INTERVAL '1' MINUTE),
    COALESCE(u.city, o.city);
```

---

## 13. Maven POM 要求

### 13.1 根 pom.xml

```xml
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 https://maven.apache.org/xsd/maven-4.0.0.xsd">

    <modelVersion>4.0.0</modelVersion>

    <groupId>com.example</groupId>
    <artifactId>realtime-compute-platform</artifactId>
    <version>1.0.0-SNAPSHOT</version>
    <packaging>pom</packaging>

    <modules>
        <module>realtime-common</module>
        <module>realtime-ingestion-service</module>
        <module>realtime-admin-service</module>
        <module>realtime-flink-jobs</module>
    </modules>

    <properties>
        <java.version>1.8</java.version>
        <spring.boot.version>2.7.18</spring.boot.version>
        <spring.cloud.version>2021.0.9</spring.cloud.version>
        <flink.version>1.19.3</flink.version>
        <flink.connector.kafka.version>3.3.0-1.19</flink.connector.kafka.version>
        <flink.connector.jdbc.version>3.3.0-1.19</flink.connector.jdbc.version>
        <oceanbase.client.version>2.4.15</oceanbase.client.version>
        <maven.compiler.source>1.8</maven.compiler.source>
        <maven.compiler.target>1.8</maven.compiler.target>
        <project.build.sourceEncoding>UTF-8</project.build.sourceEncoding>
    </properties>

    <dependencyManagement>
        <dependencies>
            <dependency>
                <groupId>org.springframework.boot</groupId>
                <artifactId>spring-boot-dependencies</artifactId>
                <version>${spring.boot.version}</version>
                <type>pom</type>
                <scope>import</scope>
            </dependency>

            <dependency>
                <groupId>org.springframework.cloud</groupId>
                <artifactId>spring-cloud-dependencies</artifactId>
                <version>${spring.cloud.version}</version>
                <type>pom</type>
                <scope>import</scope>
            </dependency>
        </dependencies>
    </dependencyManagement>

</project>
```

### 13.2 ingestion-service 依赖

必须包含：

```xml
<dependencies>
    <dependency>
        <groupId>com.example</groupId>
        <artifactId>realtime-common</artifactId>
        <version>${project.version}</version>
    </dependency>

    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-web</artifactId>
    </dependency>

    <dependency>
        <groupId>org.springframework.kafka</groupId>
        <artifactId>spring-kafka</artifactId>
    </dependency>

    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-jdbc</artifactId>
    </dependency>

    <dependency>
        <groupId>com.oceanbase</groupId>
        <artifactId>oceanbase-client</artifactId>
        <version>${oceanbase.client.version}</version>
    </dependency>

    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-actuator</artifactId>
    </dependency>
</dependencies>
```

### 13.3 flink-jobs 依赖

必须包含：

```xml
<dependencies>
    <dependency>
        <groupId>com.example</groupId>
        <artifactId>realtime-common</artifactId>
        <version>${project.version}</version>
    </dependency>

    <dependency>
        <groupId>org.apache.flink</groupId>
        <artifactId>flink-streaming-java</artifactId>
        <version>${flink.version}</version>
        <scope>provided</scope>
    </dependency>

    <dependency>
        <groupId>org.apache.flink</groupId>
        <artifactId>flink-table-api-java-bridge</artifactId>
        <version>${flink.version}</version>
        <scope>provided</scope>
    </dependency>

    <dependency>
        <groupId>org.apache.flink</groupId>
        <artifactId>flink-table-planner-loader</artifactId>
        <version>${flink.version}</version>
        <scope>provided</scope>
    </dependency>

    <dependency>
        <groupId>org.apache.flink</groupId>
        <artifactId>flink-connector-kafka</artifactId>
        <version>${flink.connector.kafka.version}</version>
    </dependency>

    <dependency>
        <groupId>org.apache.flink</groupId>
        <artifactId>flink-connector-jdbc</artifactId>
        <version>${flink.connector.jdbc.version}</version>
    </dependency>

    <dependency>
        <groupId>com.oceanbase</groupId>
        <artifactId>oceanbase-client</artifactId>
        <version>${oceanbase.client.version}</version>
    </dependency>
</dependencies>
```

---

## 14. 部署脚本要求

### 14.1 build.sh

```bash
#!/usr/bin/env bash
set -e

cd "$(dirname "$0")/../.."

mvn clean package -DskipTests
```

### 14.2 start-ingestion.sh

```bash
#!/usr/bin/env bash
set -e

APP_HOME="$(cd "$(dirname "$0")/../.." && pwd)"
JAR_PATH="$APP_HOME/realtime-ingestion-service/target/realtime-ingestion-service-1.0.0-SNAPSHOT.jar"

nohup java -jar "$JAR_PATH" \
  --spring.profiles.active=prod \
  > "$APP_HOME/ingestion-service.log" 2>&1 &
```

### 14.3 start-admin.sh

```bash
#!/usr/bin/env bash
set -e

APP_HOME="$(cd "$(dirname "$0")/../.." && pwd)"
JAR_PATH="$APP_HOME/realtime-admin-service/target/realtime-admin-service-1.0.0-SNAPSHOT.jar"

nohup java -jar "$JAR_PATH" \
  --spring.profiles.active=prod \
  > "$APP_HOME/admin-service.log" 2>&1 &
```

### 14.4 submit-flink-job.sh

```bash
#!/usr/bin/env bash
set -e

APP_HOME="$(cd "$(dirname "$0")/../.." && pwd)"
JAR_PATH="$APP_HOME/realtime-flink-jobs/target/realtime-flink-jobs-1.0.0-SNAPSHOT.jar"

flink run \
  -d \
  -c com.example.realtime.flink.OrderCityMinuteAggJob \
  "$JAR_PATH"
```

---

## 15. Flink 配置要求

`realtime-deploy/flink/flink-conf.yaml` 示例：

```yaml
jobmanager.rpc.address: localhost
jobmanager.rpc.port: 6123
jobmanager.memory.process.size: 1600m

taskmanager.memory.process.size: 2048m
taskmanager.numberOfTaskSlots: 2

parallelism.default: 2

execution.checkpointing.interval: 60s
execution.checkpointing.timeout: 5min
execution.checkpointing.min-pause: 30s

state.backend.type: rocksdb
state.checkpoints.dir: file:///tmp/flink-checkpoints
state.savepoints.dir: file:///tmp/flink-savepoints

restart-strategy.type: fixed-delay
restart-strategy.fixed-delay.attempts: 10
restart-strategy.fixed-delay.delay: 30s
```

生产环境应将 checkpoint/savepoint 目录替换为 HDFS、对象存储或可靠共享存储。

---

## 16. 最小 docker-compose 要求

用于本地开发联调，至少包含：

1. Kafka。
2. Zookeeper 或 KRaft Kafka。
3. Flink JobManager。
4. Flink TaskManager。

OceanBase 可以先使用外部已有实例；如果本地资源不足，不强制通过 docker-compose 启动 OceanBase。

---

## 17. 幂等与一致性要求

### 17.1 Spring Consumer 幂等

ODS 表必须以业务主键作为主键。

写入方式：

```sql
INSERT ... ON DUPLICATE KEY UPDATE ...
```

每条消息写入时必须记录：

```text
kafka_topic
kafka_partition
kafka_offset
sync_time
```

### 17.2 Flink JDBC Sink 幂等

ADS 表必须设置主键。

Flink SQL sink DDL 必须包含：

```sql
PRIMARY KEY (...) NOT ENFORCED
```

这样 JDBC sink 可以按主键进行 upsert。

### 17.3 一致性目标

本项目第一版定义为：

```text
Kafka -> Spring Consumer -> OceanBase ODS:
至少一次消费 + 主键幂等写入

Kafka -> Flink -> OceanBase ADS:
checkpoint + JDBC upsert 幂等写入
```

不要求第一版实现严格端到端 Exactly Once。

---

## 18. 错误处理要求

### 18.1 ingestion-service 错误处理

消费单条 Kafka 消息失败时：

1. 记录 `realtime_dead_letter`。
2. 打印完整错误日志。
3. 默认提交 offset，避免脏数据阻塞分区。
4. 保留后续通过 replay 接口重放的能力。

### 18.2 Flink 错误处理

1. 开启 checkpoint。
2. 配置 fixed-delay restart。
3. SQL 中开启 `json.ignore-parse-errors=true`。
4. 解析失败的数据后续可通过 Kafka 原始消息排查。
5. JDBC sink 设置 `sink.max-retries`。

---

## 19. REST API 最小清单

### 19.1 ingestion-service

#### 健康检查

```http
GET /api/ingestion/health
```

#### 查询死信

```http
GET /api/ingestion/dead-letters?status=NEW&page=1&pageSize=20
```

#### 更新死信状态

```http
POST /api/ingestion/dead-letters/{id}/status
Content-Type: application/json

{
  "status": "PROCESSED"
}
```

#### 创建重放任务

```http
POST /api/ingestion/replay-tasks
Content-Type: application/json

{
  "topic": "ods.order_info",
  "partitionId": 0,
  "startOffset": 100,
  "endOffset": 200
}
```

### 19.2 admin-service

#### 健康检查

```http
GET /api/admin/health
```

#### 查询 topic 配置

```http
GET /api/admin/topics
```

#### 查询 job 配置

```http
GET /api/admin/jobs
```

#### 查询 Flink job 状态

```http
GET /api/admin/flink/jobs
```

---

## 20. 测试数据

### 20.1 用户 topic 消息

topic: `ods.user_info`

```json
{
  "table": "user_info",
  "op": "c",
  "ts_ms": 1710000000000,
  "pk": {
    "user_id": "U001"
  },
  "before": null,
  "after": {
    "user_id": "U001",
    "user_name": "张三",
    "city": "上海",
    "user_level": "VIP",
    "update_time": "2026-05-17 10:00:00"
  }
}
```

### 20.2 订单 topic 消息

topic: `ods.order_info`

```json
{
  "table": "order_info",
  "op": "c",
  "ts_ms": 1710000060000,
  "pk": {
    "order_id": "O10001"
  },
  "before": null,
  "after": {
    "order_id": "O10001",
    "user_id": "U001",
    "amount": 128.50,
    "status": "PAYED",
    "city": "上海",
    "event_time": "2026-05-17 10:01:10",
    "update_time": "2026-05-17 10:01:10"
  }
}
```

---

## 21. 验收标准

### 21.1 编译验收

执行：

```bash
mvn clean package -DskipTests
```

要求：

1. 所有模块编译通过。
2. Java source/target 为 1.8。
3. 不使用 Java 9+ 语法。
4. 不使用 Spring Boot 3.x 依赖。

### 21.2 ingestion-service 验收

启动服务后：

```bash
java -jar realtime-ingestion-service/target/realtime-ingestion-service-1.0.0-SNAPSHOT.jar
```

要求：

1. 服务可以正常启动。
2. `/actuator/health` 返回 UP。
3. 向 `ods.order_info` 发送订单消息后，`ods_order_info` 表被正确 upsert。
4. 向 `ods.user_info` 发送用户消息后，`ods_user_info` 表被正确 upsert。
5. 发送错误 JSON 后，`realtime_dead_letter` 表产生记录。
6. 重复发送同一主键消息，不产生重复数据。

### 21.3 Flink Job 验收

提交作业：

```bash
flink run -d -c com.example.realtime.flink.OrderCityMinuteAggJob realtime-flink-jobs-1.0.0-SNAPSHOT.jar
```

要求：

1. Flink job 能正常启动。
2. Kafka source table 能消费消息。
3. 订单和用户能完成关联。
4. `ads_order_city_minute` 表产生分钟级聚合结果。
5. 同一 `stat_minute + city` 重复计算时，结果表按主键 upsert，而不是插入重复记录。

### 21.4 admin-service 验收

启动服务后：

```bash
java -jar realtime-admin-service/target/realtime-admin-service-1.0.0-SNAPSHOT.jar
```

要求：

1. `/actuator/health` 返回 UP。
2. `/api/admin/topics` 可查询 topic 配置。
3. `/api/admin/jobs` 可查询 job 配置。
4. `/api/admin/flink/jobs` 有可用返回，最小版本允许返回占位数据，但代码结构要预留 Flink REST API 接入。

---

## 22. 代码质量要求

1. 所有 Java 代码必须兼容 Java 1.8。
2. 不使用 Lombok，避免环境依赖问题。
3. Controller 返回统一 `Result<T>`。
4. Repository 层优先使用 `JdbcTemplate`，避免第一版引入复杂 ORM。
5. 关键服务类必须有清晰注释。
6. Kafka 消费失败必须记录日志和死信。
7. 数据库写入必须使用参数化 SQL，禁止字符串拼接业务字段。
8. Flink SQL 独立放在 resources/sql 目录，不要全部硬编码在 Java 中。
9. 所有配置项放入 application.yml，不要硬编码连接串。
10. README 中必须给出启动步骤和测试步骤。

---

## 23. README.md 要求

请生成 README.md，包含：

1. 项目简介。
2. 技术栈。
3. 模块说明。
4. 本地开发环境要求。
5. 初始化数据库步骤。
6. Kafka topic 创建步骤。
7. 编译命令。
8. 启动 ingestion-service。
9. 启动 admin-service。
10. 提交 Flink job。
11. 发送测试消息。
12. 查询 ODS 表。
13. 查询 ADS 表。
14. 常见问题排查。

---

## 24. AGENTS.md 要求

请生成 AGENTS.md，供 Codex / Claude Code 开发时遵循。

内容要求：

1. 本项目必须使用 Java 1.8。
2. Spring Boot 固定 2.7.18。
3. 不要升级到 Spring Boot 3.x。
4. 不要使用 Java 9+ API。
5. 不要使用 Lombok。
6. 优先保持最小可运行。
7. 不要引入复杂规则中心。
8. Flink SQL 放在 resources/sql。
9. 所有数据库访问使用 JdbcTemplate。
10. 新增代码必须保证 `mvn clean package -DskipTests` 通过。

---

## 25. 非目标范围

第一版不要实现以下内容：

1. 完整实时数仓建模平台。
2. Web 前端页面。
3. 动态 Flink SQL 在线编辑发布。
4. 多租户隔离。
5. 复杂权限系统。
6. 自动扩缩容。
7. 全链路 Exactly Once。
8. 数据血缘系统。
9. Flink savepoint 管理平台。
10. 复杂 ORM 框架。

---

## 26. 开发顺序建议

请按以下顺序开发：

1. 创建 Maven 多模块工程。
2. 完成 root pom 和各模块 pom。
3. 完成 realtime-common。
4. 完成数据库初始化 SQL。
5. 完成 ingestion-service 启动和健康检查。
6. 完成 Kafka consumer。
7. 完成 ODS upsert。
8. 完成死信记录。
9. 完成 admin-service 基础接口。
10. 完成 Flink SQL 文件。
11. 完成 Flink Job 主类。
12. 完成部署脚本。
13. 完成 README.md。
14. 完成 AGENTS.md。
15. 补充最小单元测试或集成测试样例。

---

## 27. 最终交付物

最终项目应包含：

```text
realtime-compute-platform/
├── pom.xml
├── realtime-common/
├── realtime-ingestion-service/
├── realtime-admin-service/
├── realtime-flink-jobs/
├── realtime-deploy/
├── README.md
└── AGENTS.md
```

并且满足：

```bash
mvn clean package -DskipTests
```

可以成功编译。

---

## 28. 给 Codex / Claude Code 的实现指令

请根据本文档直接生成完整项目代码。

实现时请遵守：

1. 以最小可运行、可编译、可部署为第一目标。
2. 不要过度设计。
3. 所有代码兼容 Java 1.8。
4. 使用 Spring Boot 2.7.18。
5. 使用 Spring Cloud 2021.0.9。
6. 使用 Flink 1.19.3。
7. 使用 OceanBase MySQL 模式。
8. 使用 JdbcTemplate 完成数据库访问。
9. 使用 Spring Kafka 完成 Kafka 消费。
10. 使用 Flink SQL 完成实时计算。
11. 使用 OceanBase JDBC sink 完成结果落库。
12. 必须生成 README.md 和 AGENTS.md。
13. 必须生成数据库初始化 SQL。
14. 必须生成启动脚本。
15. 必须保证项目结构清晰、代码可读、能通过 Maven 编译。
