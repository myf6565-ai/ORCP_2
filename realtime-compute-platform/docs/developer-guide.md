# 开发指引（Developer Guide）

> 面向：第一次接手项目的 Java 开发。
> 目标：1 小时内能本地跑通 + 知道在哪改代码 + 知道扩展套路。

## 1. 环境准备

| 工具 | 版本 | 备注 |
|------|------|------|
| JDK | 1.8（推荐 1.8.0_202+） | **不要用 Java 9+** |
| Maven | 3.9.x | 项目用过 3.9.15 验证 |
| Git | 任意 | |
| OceanBase | 4.x MySQL 模式 | 本地可用 docker / 共享开发库 |
| Kafka | 3.x（KRaft 或 Zookeeper） | 本地用 `realtime-deploy/docker-compose.yml` |
| Flink | 1.19.3 | 本地调试可不装，写 SQL 不依赖运行时 |
| IDE | IntelliJ IDEA / Kiro / VS Code | 注意把 Project SDK 设为 1.8 |

环境变量：

```bash
# Windows 用户级（cmd）
set JAVA_HOME=C:\Program Files\Java\jdk1.8.0_202
set M2_HOME=C:\tools\maven
set PATH=%M2_HOME%\bin;%PATH%
```

验证：

```bash
mvn -v   # 应输出 Apache Maven 3.9.x，Java 1.8.x
```

## 2. 一次性初始化

```bash
git clone <repo>
cd realtime-compute-platform

# 1) 编译
mvn clean package -DskipTests

# 2) 起本地 Kafka + Flink（需要 Docker）
docker compose -f realtime-deploy/docker-compose.yml up -d

# 3) 初始化数据库（按顺序）
mysql -h 127.0.0.1 -P 2881 -uroot -p < realtime-deploy/sql/001_init_ods.sql
mysql -h 127.0.0.1 -P 2881 -uroot -p < realtime-deploy/sql/002_init_ads.sql
mysql -h 127.0.0.1 -P 2881 -uroot -p < realtime-deploy/sql/003_init_meta.sql
mysql -h 127.0.0.1 -P 2881 -uroot -p < realtime-deploy/sql/004_init_dead_letter.sql

# 4) 启动两个 Spring Boot 服务（各开一个终端）
java -jar realtime-ingestion-service/target/realtime-ingestion-service-1.0.0-SNAPSHOT.jar --spring.profiles.active=dev
java -jar realtime-admin-service/target/realtime-admin-service-1.0.0-SNAPSHOT.jar --spring.profiles.active=dev

# 5) 提交 Flink 作业（如果本地 Flink 已起）
flink run -d \
  -c com.example.realtime.flink.OrderCityMinuteAggJob \
  realtime-flink-jobs/target/realtime-flink-jobs-1.0.0-SNAPSHOT.jar
```

健康检查：

- ingestion: <http://127.0.0.1:18081/api/ingestion/health>
- admin: <http://127.0.0.1:18080/api/admin/health>
- Flink Web UI: <http://127.0.0.1:8081>

## 3. 项目结构速览

```
realtime-compute-platform/
├── realtime-common/                 公共：模型 / 异常 / JSON 工具 / 全局异常处理基类
├── realtime-ingestion-service/      Spring Boot：CDC 分发 + ODS 写入
│   ├── consumer/                    Kafka 监听
│   ├── service/                     业务逻辑（含 AbstractOdsUpsertService）
│   ├── repository/                  写路径（JdbcTemplate）
│   ├── mapper/                      读路径（MyBatis）
│   ├── controller/                  REST 接口
│   ├── config/                      Bean 装配（含 Kafka 错误处理器）
│   └── web/                         全局异常处理子类
├── realtime-admin-service/          Spring Boot：管理接口
├── realtime-flink-jobs/             Flink SQL 作业
│   └── resources/sql/<场景>/         SQL 按场景分目录
└── realtime-deploy/                 SQL 初始化脚本 / 启动脚本 / docker
```

## 4. 编码规范（必读）

只列硬性规则，更详细见 [`AGENTS.md`](../AGENTS.md)：

1. **不要用 Java 9+ API**：禁止 `var`、`List.of`、`Map.of`、`String.isBlank`。
2. **不引入 Lombok**，手写 getter/setter。
3. **写路径**（消费热路径）用 `JdbcTemplate`，**读路径** / 后台 CRUD 用 MyBatis Mapper XML。
4. **SQL 必须参数化**，禁止字符串拼接业务字段。
5. **Controller 不写 try/catch**，异常交给 `BaseExceptionHandler`。
6. **入参校验** 用 `@Valid` + JSR-303 注解（`@NotBlank` / `@Min`）。
7. **日志**：SLF4J 参数化输出，消费链路必带 MDC 字段 `kafkaCoord`（已自动）。
8. **字符串字面量收敛到枚举**：`OpType` / `DeadLetterStatus`。

## 5. 扩展操作 1：新增一张 ODS 表

**例**：新增商品维表 `goods_info`，对应 `ods.goods_info` topic。

### 5.1 建表

`realtime-deploy/sql/001_init_ods.sql` 末尾追加：

```sql
CREATE TABLE IF NOT EXISTS ods_goods_info (
    goods_id        VARCHAR(64) NOT NULL,
    goods_name      VARCHAR(256),
    category        VARCHAR(64),
    price           DECIMAL(18, 2),
    update_time     DATETIME,
    is_deleted      TINYINT DEFAULT 0,
    kafka_topic     VARCHAR(128),
    kafka_partition INT,
    kafka_offset    BIGINT,
    sync_time       DATETIME DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (goods_id)
);
```

执行：`mysql … < 001_init_ods.sql`（脚本是 `IF NOT EXISTS`，重复执行无害）。

### 5.2 注册元数据

```sql
INSERT INTO realtime_topic_config (topic_name, table_name, pk_column)
VALUES ('ods.goods_info', 'ods_goods_info', 'goods_id');
```

或者改 `003_init_meta.sql` 的种子数据，再执行。

> 内存缓存默认 60 秒刷新一次（`realtime.topic-config.refresh-interval-ms`），不需要重启。

### 5.3 写 UpsertService

新增 `realtime-ingestion-service/src/main/java/com/example/realtime/ingestion/service/GoodsUpsertService.java`：

```java
package com.example.realtime.ingestion.service;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.util.Map;

@Service
public class GoodsUpsertService extends AbstractOdsUpsertService {

    private static final String UPSERT_SQL =
            "INSERT INTO ods_goods_info " +
                    "(goods_id, goods_name, category, price, update_time, " +
                    " is_deleted, kafka_topic, kafka_partition, kafka_offset, sync_time) " +
                    "VALUES (?, ?, ?, ?, ?, 0, ?, ?, ?, NOW()) " +
                    "ON DUPLICATE KEY UPDATE " +
                    " goods_name = VALUES(goods_name), " +
                    " category = VALUES(category), " +
                    " price = VALUES(price), " +
                    " update_time = VALUES(update_time), " +
                    " is_deleted = 0, " +
                    " kafka_topic = VALUES(kafka_topic), " +
                    " kafka_partition = VALUES(kafka_partition), " +
                    " kafka_offset = VALUES(kafka_offset), " +
                    " sync_time = NOW()";

    private static final String LOGICAL_DELETE_SQL =
            "UPDATE ods_goods_info SET is_deleted = 1, " +
                    " kafka_topic = ?, kafka_partition = ?, kafka_offset = ?, sync_time = NOW() " +
                    " WHERE goods_id = ?";

    public GoodsUpsertService(JdbcTemplate jdbcTemplate) {
        super(jdbcTemplate);
    }

    @Override protected String tableName()         { return "ods_goods_info"; }
    @Override public    String supportedTable()    { return "goods_info"; }
    @Override protected String primaryKeyColumn()  { return "goods_id"; }
    @Override protected String upsertSql()         { return UPSERT_SQL; }
    @Override protected String logicalDeleteSql()  { return LOGICAL_DELETE_SQL; }

    @Override
    protected Object[] upsertParams(Map<String, Object> after, ConsumerRecord<String, String> record) {
        return new Object[]{
                after.get("goods_id"),
                after.get("goods_name"),
                after.get("category"),
                after.get("price"),
                after.get("update_time"),
                record.topic(), record.partition(), record.offset()
        };
    }
}
```

### 5.4 创建 Kafka topic

```bash
kafka-topics.sh --bootstrap-server 127.0.0.1:9092 \
  --create --topic ods.goods_info --partitions 3 --replication-factor 1
```

### 5.5 重新打包并启动

```bash
mvn -pl realtime-ingestion-service package -DskipTests -am
java -jar realtime-ingestion-service/target/realtime-ingestion-service-1.0.0-SNAPSHOT.jar
```

启动日志中应能看到：

```
已注册 ODS 路由: [order_info, user_info, goods_info]
topic 配置已刷新，启用项 3 条: [ods.order_info, ods.user_info, ods.goods_info]
```

向 `ods.goods_info` 发送一条 CDC 消息，查 `ods_goods_info` 应该有数据。

**整个过程不需要改 Consumer 类、不需要改 application.yml。**

## 6. 扩展操作 2：新增一个 ADS 场景

**例**：用户等级日聚合 `user_level_daily`。

### 6.1 建结果表

`realtime-deploy/sql/002_init_ads.sql` 追加：

```sql
CREATE TABLE IF NOT EXISTS ads_user_level_daily (
    stat_date    DATE        NOT NULL,
    user_level   VARCHAR(32) NOT NULL,
    user_count   BIGINT,
    update_time  DATETIME DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (stat_date, user_level)
);
```

### 6.2 写 SQL

新建目录 `realtime-flink-jobs/src/main/resources/sql/user_level_daily/`，放四个文件：

`source_user_info.sql`：

```sql
CREATE TABLE kafka_user_info_v2 (
    user_id     STRING,
    user_level  STRING,
    update_time TIMESTAMP(3),
    WATERMARK FOR update_time AS update_time - INTERVAL '${user.watermark.delay}' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = '${kafka.topic.user}',
    'properties.bootstrap.servers' = '${kafka.bootstrap}',
    'properties.group.id' = '${kafka.group.user}',
    'scan.startup.mode' = '${kafka.startup.mode}',
    'format' = 'json',
    'json.ignore-parse-errors' = 'true'
);
```

`sink_user_level_daily.sql`：

```sql
CREATE TABLE ads_user_level_daily (
    stat_date    DATE,
    user_level   STRING,
    user_count   BIGINT,
    update_time  TIMESTAMP(3),
    PRIMARY KEY (stat_date, user_level) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = '${jdbc.url}',
    'table-name' = 'ads_user_level_daily',
    'username' = '${jdbc.username}',
    'password' = '${jdbc.password}',
    'driver' = '${jdbc.driver}',
    'sink.buffer-flush.max-rows' = '${jdbc.flush.rows}',
    'sink.buffer-flush.interval' = '${jdbc.flush.interval}',
    'sink.max-retries' = '${jdbc.max.retries}'
);
```

`insert_user_level_daily.sql`：

```sql
INSERT INTO ads_user_level_daily
SELECT
    CAST(update_time AS DATE) AS stat_date,
    user_level,
    COUNT(DISTINCT user_id) AS user_count,
    CURRENT_TIMESTAMP AS update_time
FROM kafka_user_info_v2
GROUP BY CAST(update_time AS DATE), user_level;
```

`job.properties`：

```properties
kafka.bootstrap=127.0.0.1:9092
kafka.startup.mode=earliest-offset
kafka.topic.user=ods.user_info
kafka.group.user=flink-user-level-daily
user.watermark.delay=10

jdbc.url=jdbc:oceanbase://127.0.0.1:2881/realtime_db?useUnicode=true&characterEncoding=utf8&rewriteBatchedStatements=true
jdbc.username=realtime_user
jdbc.password=realtime_pwd
jdbc.driver=com.oceanbase.jdbc.Driver
jdbc.flush.rows=500
jdbc.flush.interval=2s
jdbc.max.retries=3

checkpoint.interval.ms=60000
checkpoint.timeout.ms=300000
checkpoint.min.pause.ms=30000
```

### 6.3 提交作业（无需写 Java）

```bash
mvn -pl realtime-flink-jobs package -DskipTests -am

flink run -d \
  -c com.example.realtime.flink.GenericSqlJob \
  realtime-flink-jobs/target/realtime-flink-jobs-1.0.0-SNAPSHOT.jar \
  --sql-dir sql/user_level_daily \
  --jdbc.password '<prod-password>'
```

如果想要个独立主类（Flink Web UI 上更好认），仿 `OrderCityMinuteAggJob` 写 5 行薄包装即可。

## 7. 扩展操作 3：多 ODS 表关联聚合的 ADS 场景

§6 是单源 + GROUP BY 的入门示例。真实业务多数场景需要把多张 ODS 表关联起来，
本节给出一个完整、可直接套用的样例：

> **业务场景**：实时统计每个城市、每分钟的「VIP 用户支付订单数与金额」，
> 排除被逻辑删除的订单。结果表用于实时大屏。

涉及到的关键能力：

- 多张 Kafka source 表（订单 + 用户）
- 一张 Kafka 维表（商品分类）做 lookup join，模拟「带主键的实时维表」
- watermark + 1 分钟窗口 + GROUP BY 多列
- 过滤 `is_deleted = 0`（与 ODS 镜像保持一致语义）

最终产出：`ads_vip_pay_city_minute`。

### 7.1 数据流图

```mermaid
flowchart LR
    K1[(ods.order_info<br/>事件流)]
    K2[(ods.user_info<br/>用户维度)]
    K3[(ods.goods_info<br/>商品维度)]
    SO[kafka_order_info_v1<br/>WATERMARK]
    SU[kafka_user_info_v1<br/>视为 changelog]
    SG[kafka_goods_info_v1<br/>lookup 维表]
    J1[interval JOIN<br/>order × user]
    J2[lookup JOIN<br/>× goods]
    F[WHERE user_level='VIP'<br/>AND status='PAYED'<br/>AND is_deleted=0]
    W[TUMBLE 1 min<br/>group by city, category]
    SK[(ads_vip_pay_city_minute<br/>JDBC upsert)]

    K1 --> SO --> J1
    K2 --> SU --> J1
    J1 --> J2
    K3 --> SG --> J2
    J2 --> F --> W --> SK
```

### 7.2 第一步：建结果表

`realtime-deploy/sql/002_init_ads.sql` 末尾追加：

```sql
CREATE TABLE IF NOT EXISTS ads_vip_pay_city_minute (
    stat_minute     DATETIME      NOT NULL,
    city            VARCHAR(64)   NOT NULL,
    category        VARCHAR(64)   NOT NULL,
    pay_order_count BIGINT,
    pay_amount      DECIMAL(18, 2),
    update_time     DATETIME DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (stat_minute, city, category)
);
```

执行：`mysql … < 002_init_ads.sql`（脚本是 IF NOT EXISTS，可重复跑）。

### 7.3 第二步：确认 ODS 已就位

本场景依赖 3 张 ODS 表，先在 `realtime_topic_config` 中确认配置存在：

```sql
SELECT topic_name, table_name, enabled FROM realtime_topic_config
WHERE topic_name IN ('ods.order_info','ods.user_info','ods.goods_info');
```

如缺 `ods.goods_info`，按 [§5 新增 ODS 表](#5-扩展操作-1新增一张-ods-表) 完整流程接入。

### 7.4 第三步：建场景目录

```
realtime-flink-jobs/src/main/resources/sql/vip_pay_city_minute/
├── job.properties
├── source_order_info.sql
├── source_user_info.sql
├── source_goods_info.sql
├── sink_vip_pay_city_minute.sql
└── insert_vip_pay_city_minute.sql
```

文件名前缀决定字典序：`source_*` < `sink_*` < `insert_*`，
`FlinkSqlExecutor.executeFromDirectory` 按这个顺序依次执行，依赖关系自然满足。

### 7.5 第四步：写 source 表 DDL

#### 7.5.1 订单事件流（带 watermark）

`source_order_info.sql`：

```sql
CREATE TABLE kafka_order_info_v1 (
    order_id     STRING,
    user_id      STRING,
    goods_id     STRING,
    amount       DECIMAL(18, 2),
    status       STRING,
    city         STRING,
    is_deleted   INT,
    event_time   TIMESTAMP(3),
    update_time  TIMESTAMP(3),
    WATERMARK FOR event_time AS event_time - INTERVAL '${order.watermark.delay}' SECOND
) WITH (
    'connector'                       = 'kafka',
    'topic'                           = '${kafka.topic.order}',
    'properties.bootstrap.servers'    = '${kafka.bootstrap}',
    'properties.group.id'             = '${kafka.group.vip_pay_order}',
    'scan.startup.mode'               = '${kafka.startup.mode}',
    'format'                          = 'json',
    'json.ignore-parse-errors'        = 'true',
    'json.fail-on-missing-field'      = 'false'
);
```

要点：

- 字段集只列**本场景需要**的列，不要从 ODS 表照搬全部列。
- `WATERMARK` 必须基于事件时间字段；上游消息里没有事件时间时，建议先在 ODS 上游补齐。
- 每个场景使用独立的 `group.id`，**不要复用 `ods.order_info` 的 ingestion 消费组**。

#### 7.5.2 用户维度（与订单做 interval join）

`source_user_info.sql`：

```sql
CREATE TABLE kafka_user_info_v1 (
    user_id     STRING,
    user_level  STRING,
    city        STRING,                       -- 用户城市，可能比订单 city 更准
    is_deleted  INT,
    update_time TIMESTAMP(3),
    WATERMARK FOR update_time AS update_time - INTERVAL '${user.watermark.delay}' SECOND
) WITH (
    'connector'                       = 'kafka',
    'topic'                           = '${kafka.topic.user}',
    'properties.bootstrap.servers'    = '${kafka.bootstrap}',
    'properties.group.id'             = '${kafka.group.vip_pay_user}',
    'scan.startup.mode'               = '${kafka.startup.mode}',
    'format'                          = 'json',
    'json.ignore-parse-errors'        = 'true',
    'json.fail-on-missing-field'      = 'false'
);
```

#### 7.5.3 商品维度（lookup 模式）

商品改动相对低频，且每条订单都需要查一次 category，适合用 lookup join。
为简化样例，仍然从 Kafka 读，启动后会一次性读完最近 N 条：

`source_goods_info.sql`：

```sql
CREATE TABLE kafka_goods_info_v1 (
    goods_id    STRING,
    category    STRING,
    is_deleted  INT,
    update_time TIMESTAMP(3),
    PRIMARY KEY (goods_id) NOT ENFORCED
) WITH (
    'connector'                       = 'upsert-kafka',
    'topic'                           = '${kafka.topic.goods}',
    'properties.bootstrap.servers'    = '${kafka.bootstrap}',
    'properties.group.id'             = '${kafka.group.vip_pay_goods}',
    'key.format'                      = 'json',
    'value.format'                    = 'json',
    'value.json.ignore-parse-errors'  = 'true'
);
```

要点：

- 使用 `upsert-kafka` 让 Flink 自动维护一份按 `goods_id` 主键的最新视图，
  与 lookup join 配合相当于「Kafka 上的实时维表」。
- 上游需要使用 `goods_id` 作为 Kafka 消息的 key 才能被 `upsert-kafka` 解析。
  如果上游目前不带 key，先与上游约定，或者把 lookup 改成普通流 join。

> **替代方案**：如果维表数据量大、变化少，可以直接用 JDBC connector 从
> `ods_goods_info` 做 lookup join，省去再过一次 Kafka：
>
> ```sql
> CREATE TABLE jdbc_goods_info (
>     goods_id   STRING,
>     category   STRING,
>     PRIMARY KEY (goods_id) NOT ENFORCED
> ) WITH (
>     'connector' = 'jdbc',
>     'url'       = '${jdbc.url}',
>     'table-name'= 'ods_goods_info',
>     'username'  = '${jdbc.username}',
>     'password'  = '${jdbc.password}',
>     'driver'    = '${jdbc.driver}',
>     'lookup.cache.max-rows' = '50000',
>     'lookup.cache.ttl'      = '5 min'
> );
> ```

### 7.6 第五步：写 sink 表 DDL

`sink_vip_pay_city_minute.sql`：

```sql
CREATE TABLE ads_vip_pay_city_minute (
    stat_minute     TIMESTAMP(3),
    city            STRING,
    category        STRING,
    pay_order_count BIGINT,
    pay_amount      DECIMAL(18, 2),
    update_time     TIMESTAMP(3),
    PRIMARY KEY (stat_minute, city, category) NOT ENFORCED
) WITH (
    'connector'                  = 'jdbc',
    'url'                        = '${jdbc.url}',
    'table-name'                 = 'ads_vip_pay_city_minute',
    'username'                   = '${jdbc.username}',
    'password'                   = '${jdbc.password}',
    'driver'                     = '${jdbc.driver}',
    'sink.buffer-flush.max-rows' = '${jdbc.flush.rows}',
    'sink.buffer-flush.interval' = '${jdbc.flush.interval}',
    'sink.max-retries'           = '${jdbc.max.retries}'
);
```

主键三列必须与 OB 物理表主键一致，JDBC connector 才会走 upsert。

### 7.7 第六步：写聚合 INSERT

`insert_vip_pay_city_minute.sql`：

```sql
INSERT INTO ads_vip_pay_city_minute
SELECT
    TUMBLE_START(o.event_time, INTERVAL '1' MINUTE) AS stat_minute,
    COALESCE(u.city, o.city)                        AS city,
    g.category                                      AS category,
    COUNT(*)                                        AS pay_order_count,
    SUM(o.amount)                                   AS pay_amount,
    CURRENT_TIMESTAMP                               AS update_time
FROM kafka_order_info_v1 AS o
JOIN kafka_user_info_v1  AS u
       ON o.user_id = u.user_id
      AND o.event_time BETWEEN u.update_time - INTERVAL '1' HOUR
                           AND u.update_time + INTERVAL '1' HOUR
LEFT JOIN kafka_goods_info_v1 FOR SYSTEM_TIME AS OF o.event_time AS g
       ON o.goods_id = g.goods_id
WHERE o.status = 'PAYED'
  AND o.is_deleted = 0
  AND u.user_level = 'VIP'
  AND u.is_deleted = 0
  AND (g.is_deleted IS NULL OR g.is_deleted = 0)
GROUP BY
    TUMBLE(o.event_time, INTERVAL '1' MINUTE),
    COALESCE(u.city, o.city),
    g.category;
```

逐项解释：

| 关键点 | 说明 |
|--------|------|
| `interval JOIN`（订单 × 用户） | 限定 `o.event_time` 与 `u.update_time` 在 ±1 小时内匹配，避免无界 state 增长。区间根据业务实际改写 |
| `FOR SYSTEM_TIME AS OF`（订单 × 商品） | Lookup join 语法，用订单事件时间去查商品的「当时版本」。`upsert-kafka` 维表会保证按 PK 取最新值 |
| `LEFT JOIN ... goods` | 商品有可能上游延迟、查不到时不希望漏掉订单，因此用 LEFT。如果业务要求严格关联，改回 INNER JOIN |
| `WHERE ... is_deleted = 0` | 与 ODS 镜像语义对齐；用 `IS NULL OR = 0` 保护 LEFT JOIN 没匹配的情况 |
| `COALESCE(u.city, o.city)` | 用户维表优先，缺失回退订单 city，与 §6 中样例一致 |
| `GROUP BY TUMBLE + city + category` | 多列聚合，主键 `(stat_minute, city, category)` 与 sink 主键对齐 |

### 7.8 第七步：默认参数

`job.properties`：

```properties
# Kafka
kafka.bootstrap=127.0.0.1:9092
kafka.startup.mode=earliest-offset
kafka.topic.order=ods.order_info
kafka.topic.user=ods.user_info
kafka.topic.goods=ods.goods_info
kafka.group.vip_pay_order=flink-vip-pay-city-minute-order
kafka.group.vip_pay_user=flink-vip-pay-city-minute-user
kafka.group.vip_pay_goods=flink-vip-pay-city-minute-goods

# Watermark 容忍延迟（秒）
order.watermark.delay=10
user.watermark.delay=30

# OceanBase JDBC sink
jdbc.url=jdbc:oceanbase://127.0.0.1:2881/realtime_db?useUnicode=true&characterEncoding=utf8&rewriteBatchedStatements=true
jdbc.username=realtime_user
jdbc.password=realtime_pwd
jdbc.driver=com.oceanbase.jdbc.Driver
jdbc.flush.rows=500
jdbc.flush.interval=2s
jdbc.max.retries=3

# Flink runtime
checkpoint.interval.ms=60000
checkpoint.timeout.ms=300000
checkpoint.min.pause.ms=30000
```

每个 source 用独立 `group.id`，避免 ingestion-service 与本作业互相抢占消费进度。

### 7.9 第八步：提交作业

```bash
mvn -pl realtime-flink-jobs package -DskipTests -am

# 本地（dev）
/opt/flink/bin/flink run -d \
  -c com.example.realtime.flink.GenericSqlJob \
  realtime-flink-jobs/target/realtime-flink-jobs-1.0.0-SNAPSHOT.jar \
  --sql-dir sql/vip_pay_city_minute

# 生产（prod，覆盖连接信息）
/opt/flink/bin/flink run -d \
  -c com.example.realtime.flink.GenericSqlJob \
  /opt/realtime/realtime-flink-jobs-1.0.0-SNAPSHOT.jar \
  --sql-dir sql/vip_pay_city_minute \
  --kafka.bootstrap kafka-1.biz:9092,kafka-2.biz:9092,kafka-3.biz:9092 \
  --jdbc.url 'jdbc:oceanbase://ob-host:2881/realtime_db?...' \
  --jdbc.username realtime_user \
  --jdbc.password '<prod>'
```

### 7.10 第九步：本地验证

按下面顺序发测试消息：

```bash
# 1) 用户维度（先于订单）
docker exec -i realtime-kafka kafka-console-producer.sh \
  --bootstrap-server 127.0.0.1:9092 --topic ods.user_info <<'EOF'
{"table":"user_info","op":"c","ts_ms":1715900000000,"pk":{"user_id":"U001"},"after":{"user_id":"U001","user_level":"VIP","city":"上海","is_deleted":0,"update_time":"2026-05-17 09:00:00"}}
EOF

# 2) 商品维度
docker exec -i realtime-kafka kafka-console-producer.sh \
  --bootstrap-server 127.0.0.1:9092 --topic ods.goods_info \
  --property "parse.key=true" --property "key.separator=:" <<'EOF'
{"goods_id":"G001"}:{"goods_id":"G001","category":"3C","is_deleted":0,"update_time":"2026-05-17 09:00:00"}
EOF

# 3) 订单事件
docker exec -i realtime-kafka kafka-console-producer.sh \
  --bootstrap-server 127.0.0.1:9092 --topic ods.order_info <<'EOF'
{"table":"order_info","op":"c","ts_ms":1715900060000,"pk":{"order_id":"O10001"},"after":{"order_id":"O10001","user_id":"U001","goods_id":"G001","amount":128.50,"status":"PAYED","city":"上海","is_deleted":0,"event_time":"2026-05-17 09:01:10","update_time":"2026-05-17 09:01:10"}}
EOF
```

约 1 分钟后（waiting watermark + 容忍延迟），查 ADS：

```sql
SELECT * FROM realtime_db.ads_vip_pay_city_minute ORDER BY stat_minute DESC LIMIT 10;
```

预期至少有一行：`stat_minute=2026-05-17 09:01:00, city=上海, category=3C,
pay_order_count=1, pay_amount=128.50`。

### 7.11 容易踩的坑

| 现象 | 原因 | 处理 |
|------|------|------|
| ADS 永远没数据 | watermark 没推进 | 见 [故障排查 §5.3](troubleshooting.md#53-ads-表停止更新) |
| Lookup join 全是 null | 商品 topic 没用 `goods_id` 作 Kafka key | 改上游或改用 JDBC lookup |
| 状态无限增长 | interval join 区间过大或没限定区间 | 收紧 `BETWEEN ... AND ...` 区间 |
| 重复结果 | sink PRIMARY KEY 没写或与 OB 表不一致 | 检查 `sink_*.sql` 与 OB DDL |
| `is_deleted` 没过滤 | 上游漏发字段、JSON 解析得到 null | DDL 中字段类型 INT，配合 `IS NULL OR = 0` |
| 聚合结果和 ODS 对账对不上 | 用户 / 商品维度延迟到达，导致部分订单当时 `user_level` 还不是 VIP | 拉长 user 流 watermark 容忍 + 复盘业务时序 |

### 7.12 与单源场景的关键区别

| 维度 | §6 单源 | §7 多源 |
|------|---------|---------|
| 复杂度 | 1 张 source + 1 个 sink | N 张 source（含 lookup） + 1 个 sink |
| state 风险 | 仅窗口 state | + join state，必须限定区间 |
| watermark | 单流推进 | 多流取 min，慢的会拖累整体 |
| 消费组 | 1 个 | 每张表独立 group.id |
| 调试要点 | 看窗口触发 | 还要看 join 是否命中 |

调试时按「source 流量 → join 命中率 → 过滤后行数 → 窗口触发 → sink 输出」
这条链路逐段查 metric，能 80% 覆盖问题定位。

### 7.13 给新 ADS 场景接入对账（约 15 分钟）

新增的 ADS 场景上线后，建议同步把它纳入 admin-service 的对账 worker。
本仓库的对账实现已用枚举注册的方式做了扩展点，添加场景只需 4 步：

1. **在 `ReconciliationMapper.java` 加两条 SQL 方法**（一对：直接读 ADS、ODS 端重聚合）：
   ```java
   List<Map<String, Object>> aggregateAdsXxxMinute(@Param("startTime") String s,
                                                   @Param("endTime")   String e);
   List<Map<String, Object>> reaggregateOdsXxxMinute(@Param("startTime") String s,
                                                     @Param("endTime")   String e);
   ```

2. **在 `ReconciliationMapper.xml` 实现这两条 SQL**。
   注意 ODS 端重聚合的口径要与 Flink SQL 严格一致：相同的过滤条件（如 `status='PAYED'`）、
   相同的字段组合（`COALESCE`、`DATE_FORMAT(event_time, '%Y-%m-%d %H:%i:00')` 等）。

3. **在 `ReconciliationService.AdsScenario` 枚举里加一行**，绑定表名、维度键
   与上面两条方法：
   ```java
   XXX_MINUTE("ads_xxx_minute", new String[]{"stat_minute", "city", "category"}) {
       List<Map<String, Object>> fetchAds(ReconciliationMapper m, String s, String e) {
           return m.aggregateAdsXxxMinute(s, e);
       }
       List<Map<String, Object>> fetchOds(ReconciliationMapper m, String s, String e) {
           return m.reaggregateOdsXxxMinute(s, e);
       }
   };
   ```

4. **把 ADS 表名加到配置**（让 worker 自动跑）：
   ```yaml
   realtime:
     reconciliation:
       worker:
         ads-tables: ads_order_city_minute,ads_vip_pay_city_minute,ads_xxx_minute
   ```

完成后无需改 Controller，`GET /api/admin/reconciliation/ads?table=ads_xxx_minute&...`
即可直接调用；定时 worker 也会按相同周期把结果写入 `realtime_reconciliation_result`。

口径校准 checklist（避免「Flink 算法 vs SQL 重聚合」的差异）：

- 时间维度：用 `event_time` 还是 `update_time`？ODS 重聚合必须与 Flink 的 watermark 字段一致。
- 城市口径：Flink 用 `COALESCE(u.city, o.city)` 时，ODS SQL 也要照搬。
- VIP / 状态过滤：用户表脏数据要先过滤 `is_deleted = 0`，否则 ODS 算出来比 ADS 多。
- 商品维表 lookup miss 行为：Flink LEFT JOIN，ODS 重聚合也用 LEFT JOIN。
- 金额精度：DECIMAL 加和顺序不同会有 ±0.01 的差，可调 `realtime.reconciliation.ads.amount-threshold`。

## 8. 调试技巧

### 8.1 单元 / 集成测试

仓库当前没有强制测试，但鼓励为新增 Service 写测试。建议组合：

- `OrderUpsertServiceTest`：`@JdbcTest` + H2 内存库（语法兼容 OB MySQL 子集）。
- 消费链路：`@EmbeddedKafka`（Spring Kafka Test 已在依赖里）。

测试运行：

```bash
mvn test
```

### 8.2 IDE 直跑 Spring Boot

直接运行 `IngestionApplication` / `AdminApplication`，确认 Run Configuration 中
`Active profiles=dev`、`JRE=1.8`。

### 8.3 IDE 直跑 Flink 作业

`OrderCityMinuteAggJob` 可以直接 main 方法跑，但需要：

- 把 `flink-streaming-java`、`flink-table-api-java-bridge`、`flink-table-planner-loader`
  的 `<scope>` 临时改 `compile`（**不要提交**）。
- IDE Run Config 中加上 `--kafka.bootstrap=127.0.0.1:9092` 等必要参数。

### 8.4 看死信

```bash
curl 'http://127.0.0.1:18081/api/ingestion/dead-letters?status=NEW&pageSize=10'
```

修复后把状态改成 PROCESSED：

```bash
curl -XPOST -H 'Content-Type: application/json' \
  http://127.0.0.1:18081/api/ingestion/dead-letters/123/status \
  -d '{"status":"PROCESSED"}'
```

### 8.5 查 Kafka 消费进度

```bash
kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:9092 \
  --describe --group realtime-ingestion-group
```

`LAG` 持续增长意味着 ingestion-service 已跟不上，需要扩容或检查 OB 写入。

## 9. 常用命令速查

| 操作 | 命令 |
|------|------|
| 全量编译 | `mvn clean package -DskipTests` |
| 仅编译某个模块 | `mvn -pl realtime-ingestion-service package -DskipTests -am` |
| 跳过部分模块 | `mvn package -pl '!realtime-flink-jobs'` |
| 看依赖树 | `mvn dependency:tree -Dverbose` |
| 找代码 | `grep -R "ods_order_info" --include='*.java'` |
| 看 Spring Boot 实际配置 | `GET /actuator/configprops` |
| 看 Spring Boot 健康详情 | `GET /actuator/health` |
| 启动一个已注册的 Flink 作业 | `curl -X POST http://localhost:18080/api/admin/flink/jobs/<name>/start` |
| 停止 Flink 作业（出 savepoint） | `curl -X POST http://localhost:18080/api/admin/flink/jobs/<name>/stop` |
| 列已注册作业 + 实时状态 | `curl http://localhost:18080/api/admin/flink/jobs/runtime` |
| 触发一次 ODS 对账 | `curl 'http://localhost:18080/api/admin/reconciliation/ods?table=ods_order_info&startTime=2026-05-17T10:00:00&endTime=2026-05-17T10:30:00'` |
| 查最近 50 条对账结果 | `curl 'http://localhost:18080/api/admin/reconciliation/results?limit=50'` |

## 10. 提交规范

- 分支命名：`feature/<scope>-<topic>` 或 `fix/<ticket>`。
- 提交前必须本地 `mvn clean package -DskipTests` 通过。
- PR 描述需写清：动机、改动点、测试方式、风险。
- AGENTS.md 中的硬约束在评审时会逐条检查。
