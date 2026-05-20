# AGENTS.md

本文件给 Codex / Claude Code 等 AI 协作者使用。在本仓库做任何改动前，请先阅读
并遵守以下硬性约束。

## 1. 语言与运行时

1. 项目必须使用 **Java 1.8** 编译运行。
2. **不要**升级到 Spring Boot 3.x，Spring Boot 固定为 **2.7.18**。
3. **不要**使用 Java 9+ 的 API（例如 `var`、`List.of`、`Map.of`、
   `Optional.isEmpty`、`String.isBlank` 等）。如需类似能力请用 Java 1.8 写法
   或封装到工具类。
4. 不引入 Lombok。手写 getter/setter，避免环境依赖问题。

## 2. 框架版本

- Spring Cloud：`2021.0.9`
- MyBatis Spring Boot Starter：`2.3.2`
- Apache Flink：`1.19.3`
- Flink Kafka 连接器：`3.3.0-1.19`
- Flink JDBC 连接器：`3.3.0-1.19`
- OceanBase 驱动：`com.oceanbase:oceanbase-client:2.4.15`，driver class
  必须是 `com.oceanbase.jdbc.Driver`。

## 3. 数据库访问

1. **写路径（消费热路径，例如 ODS upsert / 死信 insert）**优先使用
   `JdbcTemplate` + 显式参数化 SQL，避免 MyBatis 解析开销与 SqlSession 生命周期。
2. **读路径与 CRUD（管理接口、查询、状态变更）**使用 MyBatis Mapper：
   - Mapper 接口位于 `<module>.mapper` 包，加 `@Mapper`。
   - SQL 写在 `resources/mapper/*.xml`，用 `<resultMap>` 与 `<sql>` 复用。
3. SQL 必须参数化（`?` 或 `#{}`），禁止字符串拼接业务字段。
4. ODS / ADS 表写入必须有业务主键，并使用 `INSERT ... ON DUPLICATE KEY UPDATE`
   或 Flink JDBC sink 的主键 upsert 语义保证幂等。
5. SQL 语法保持 MySQL 兼容，避免 OceanBase 私有语法。

## 4. Kafka 消费

1. 关闭自动提交 offset，使用 `manual_immediate` ack 模式。
2. **统一使用 `CdcDispatcherConsumer` 单一分发**：所有 ODS topic 由它监听并
   按 `msg.table` 路由到对应的 `AbstractOdsUpsertService` 子类。**不要再写
   per-topic 的 Consumer 类**。
3. 消费方法本身不要 try/catch；异常由容器级 `DefaultErrorHandler` +
   `deadLetterRecoverer`（见 `KafkaConsumerConfig`）兜底。
4. 写入 ODS 时记录 `kafka_topic / kafka_partition / kafka_offset / sync_time`。
5. 新增表必须在 `realtime_topic_config` 中登记一行；分发消费者会按该表过滤
   未启用的 topic。

## 5. 新增 ODS 表（约 20 分钟）

1. 在 `001_init_ods.sql` 追加 DDL（业务列 + 通用列 + 主键）。
2. 在 `003_init_meta.sql` 追加 `realtime_topic_config` 行。
3. 在 ingestion-service 新增一个继承 `AbstractOdsUpsertService` 的
   `@Service`，实现 5 个抽象方法。
4. 创建对应的 Kafka topic，命名 `ods.<table_name>`。

不需要：新建 Consumer / 修改 application.yml / 改启动脚本。

## 6. Flink 作业

1. SQL 必须放在 `realtime-flink-jobs/src/main/resources/sql/<场景>/`，
   按 `source_*.sql / sink_*.sql / insert_*.sql` 命名（依赖文件名字典序）。
2. 连接信息一律使用 `${...}` 占位符；默认值放在场景目录下的
   `job.properties`，运行期通过命令行 `--key value` 覆盖。
3. **新增场景应优先使用 `GenericSqlJob`** 提交，主类只在确实需要独立 Web UI
   名称或脚本入口时才写一个薄包装。
4. JSON 解析必须开启 `json.ignore-parse-errors=true`，避免单条脏数据导致整个
   作业失败。

## 7. 配置与机密

1. 所有连接串、账号密码、bootstrap 地址必须放在 `application.yml`，prod
   profile **必须**通过环境变量注入（`${DB_URL}` 不带默认值），缺失时启动
   失败比误用本地默认值安全。
2. **不要**把生产凭据写死在代码或 YAML 默认值里。

## 8. 编码规范

1. Controller 返回统一 `Result<T>`；**不要**在 Controller 里写 try/catch，
   异常交给 `BaseExceptionHandler`（每个 Service 一个 `@RestControllerAdvice`
   子类即可）。
2. 入参校验使用 `@Valid` + JSR-303 注解（`@NotBlank`、`@Min` 等）。
3. 业务异常优先抛出 `BizException` / `ErrorCodeException`。
4. 日志使用 SLF4J 参数化输出；消费路径必须使用 MDC 字段 `kafkaCoord`，
   日志 pattern 已自动展示。
5. 关键 Service / 消费者必须有清晰中文注释，至少描述「做什么、什么时候被调用」。
6. 字符串字面量收敛到枚举（如 `OpType` / `DeadLetterStatus`），禁止散落
   `"c"/"u"/"NEW"` 等字面量。

## 9. 构建与测试

1. 任何提交前必须执行：
   ```bash
   mvn clean package -DskipTests
   ```
   并保证全部模块编译通过。
2. 不强制要求新增功能附带单元测试，但已有的测试不能被破坏。
3. 不要修改根 `pom.xml` 中的版本号，除非有充分理由并同步更新本文件。

## 10. 范围控制

第一版**不要**引入：

- 完整实时数仓建模平台 / 在线 SQL 编辑发布
- Web 前端页面
- 多租户、复杂权限、规则中心
- 自动扩缩容、savepoint 管理平台、数据血缘
- 强一致 / 端到端 Exactly Once

如需扩展，先在 issue / 设计文档里说明，再讨论增量演进。

## 11. 文件位置规则

- Java 主代码：`<module>/src/main/java/...`
- 测试代码：`<module>/src/test/java/...`
- Spring 配置：`<module>/src/main/resources/application*.yml`
- MyBatis Mapper XML：`<module>/src/main/resources/mapper/*.xml`
- Flink SQL：`realtime-flink-jobs/src/main/resources/sql/<scenario>/*.sql`
- 部署脚本与初始化 SQL：`realtime-deploy/`

新增表 / topic 请同步更新：

1. `realtime-deploy/sql/` 中对应的初始化脚本
2. `realtime_topic_config` 种子数据（`003_init_meta.sql`）
3. README 中相关章节
