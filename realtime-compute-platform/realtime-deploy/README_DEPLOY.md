# 部署说明

> **完整部署手册**见 [`../docs/deployment-guide.md`](../docs/deployment-guide.md)。
> 本文件聚焦于本目录内脚本和文件的用法。

本目录提供实时计算平台的部署所需文件，包括初始化 SQL、启动脚本和参考配置。

## 目录结构

```
realtime-deploy/
├── docker-compose.yml          # 本地开发依赖栈（Kafka + Flink）
├── flink/
│   └── flink-conf.yaml         # Flink 参考配置
├── sql/
│   ├── 001_init_ods.sql        # ODS 表初始化
│   ├── 002_init_ads.sql        # ADS 结果表初始化
│   ├── 003_init_meta.sql       # topic_config / job_config 及种子数据
│   ├── 004_init_dead_letter.sql# 死信表与重放任务表
│   └── 005_init_reconciliation.sql # 对账结果表
└── scripts/
    ├── build.sh                # mvn clean package -DskipTests
    ├── start-ingestion.sh      # 后台启动 ingestion-service
    ├── start-admin.sh          # 后台启动 admin-service
    ├── submit-flink-job.sh     # 提交 Flink 作业，支持透传 --key value 参数
    └── stop-flink-job.sh       # flink stop / cancel 辅助脚本
```

## 本地快速启动

1. 准备一个可用的 OceanBase MySQL 模式实例（推荐 4.x），按顺序执行 `sql/`
   下的脚本。
2. 启动本地 Kafka 与 Flink：
   ```bash
   docker compose -f realtime-deploy/docker-compose.yml up -d
   ```
3. 编译项目：
   ```bash
   ./realtime-deploy/scripts/build.sh
   ```
4. 启动 Spring Boot 服务：
   ```bash
   ./realtime-deploy/scripts/start-ingestion.sh
   ./realtime-deploy/scripts/start-admin.sh
   ```
5. 提交 Flink SQL 作业（任意额外的 `--key value` 都会透传到作业）：
   ```bash
   ./realtime-deploy/scripts/submit-flink-job.sh \
       --kafka.bootstrap 127.0.0.1:9092
   ```

## 生产部署清单

- **必须**通过环境变量注入连接信息：`DB_URL`、`DB_USERNAME`、`DB_PASSWORD`、
  `KAFKA_BOOTSTRAP`、`FLINK_REST_URL`。`application-prod.yml` 不再提供默认值，
  缺失任何一项都会让服务启动失败。
- 提交 Flink 作业时通过命令行覆盖 SQL 占位符，例如：
  ```bash
  flink run -d -c com.example.realtime.flink.GenericSqlJob \
    realtime-flink-jobs.jar \
    --sql-dir sql/order_city_minute \
    --kafka.bootstrap kafka1:9092 \
    --jdbc.url 'jdbc:oceanbase://prod-host:2881/realtime_db?...' \
    --jdbc.password '<from secret manager>'
  ```
- 将 `state.checkpoints.dir` / `state.savepoints.dir` 设置为可靠的共享存储
  （HDFS 或对象存储）。
- 为启动脚本写出的日志文件配置日志轮转。
- 配置网络策略，仅允许 admin / ingestion 服务访问 OceanBase，仅允许 Flink
  集群访问 Kafka。
