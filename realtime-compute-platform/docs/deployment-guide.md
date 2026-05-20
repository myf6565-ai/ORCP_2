# 部署手册（Deployment Guide）

> 面向：实施 / 部署工程师。
> 目标：从 0 到一套可运行的环境。
>
> **范围说明**：本手册只覆盖本系统自身组件的部署，下列依赖被视为前置条件
> 由其它团队提供，本文不展开：
>
> - 操作系统（Linux）、JDK 1.8 已就位
> - OceanBase 4.x（MySQL 模式）已部署且账号可申请
> - Kafka 集群由外部业务系统通过 jar/SDK 提供 topic 与消息，本系统作为消费方
>
> 本系统需要自行部署的组件是：
> 1. Flink 集群（中间件）
> 2. ingestion-service / admin-service（Spring Boot 应用）
> 3. Flink SQL 作业（jar 包提交）

## 1. 部署拓扑

```mermaid
flowchart LR
    subgraph EXT[外部依赖（不在本手册范围）]
        K[(Kafka 集群<br/>外部业务系统)]
        OB[(OceanBase<br/>MySQL 模式)]
    end

    subgraph SELF[本系统部署范围]
        subgraph N1[节点 1：应用层]
            I[ingestion-service<br/>:18081]
            A[admin-service<br/>:18080]
        end
        subgraph N2[节点 2：Flink 集群]
            JM[JobManager :8081]
            TM1[TaskManager-1]
            TM2[TaskManager-2]
        end
    end

    K -->|消费 ods.*| I
    K -->|消费 ods.*| JM
    I --> OB
    JM --> OB
    A --> OB
    A -. HTTP .-> JM
```

最小可生产部署（建议）：

| 组件 | 副本数 | 单机配置 |
|------|--------|----------|
| ingestion-service | ≥ 2 | 2C / 4G |
| admin-service | ≥ 2 | 1C / 2G |
| Flink JobManager | 1（HA 模式 ≥ 2） | 2C / 4G |
| Flink TaskManager | ≥ 2 | 2C / 4G，可水平扩 |

## 2. 环境矩阵

| 环境 | profile | OceanBase | Kafka | Flink | 用途 |
|------|---------|-----------|-------|-------|------|
| 本地 dev | `dev` | 共享开发库 | 外部测试 topic | 单机 Standalone（本节 §4 描述） | 个人调试 |
| 测试 test | `dev`（参数覆盖） | 测试集群 | 测试 topic | Standalone 集群 | 集成测试 |
| 生产 prod | `prod`（强制环境变量） | 生产集群 | 生产 topic | Standalone HA / YARN / K8s | 业务运行 |

## 3. 前置条件清单

下列项目由其它团队提供，部署本系统前需要全部就位并记录到部署单：

| 项 | 验收方式 |
|----|----------|
| Linux 主机 ≥ 4 台（可合并），互通 | `ping`、`nc -vz` |
| JDK 1.8 已安装并在 PATH 中 | `java -version` 输出 1.8.x |
| OceanBase 4.x MySQL 模式连通，应用账号 `realtime_user` 已创建 | `mysql -h ... -urealtime_user -p` 能登录 |
| OceanBase 上已建库 `realtime_db`，并对 `realtime_user` 授予 SELECT/INSERT/UPDATE/DELETE 权限 | `SHOW GRANTS FOR realtime_user;` |
| Kafka 接入信息：bootstrap、topic 列表、消费 ACL 已开通 | 用 `kafka-console-consumer.sh` 能从外部 broker 拉到一条样例消息 |
| Flink 安装包下载 / 内网镜像可用 | 见 §4.1 |
| 部署机能访问公网或内网 Maven 仓库（仅首次） | `curl https://repo.maven.apache.org/` |

> 如果是离线环境，请提前把 Flink tarball 与本系统 jar 包拷贝到部署机。

## 4. Flink 集群部署（Standalone 模式）

下面以**生产推荐的 Standalone 集群模式**为例，单机调试也基于同一套包，
只是把 JM/TM 起在同一台机器上即可。

### 4.1 下载 Flink 安装包

到所有 Flink 节点上执行（或在跳板机下载后分发）：

```bash
# 以 Flink 1.19.3 为例，对应本项目要求
FLINK_VERSION=1.19.3
SCALA_VERSION=2.12

cd /opt
wget https://archive.apache.org/dist/flink/flink-${FLINK_VERSION}/flink-${FLINK_VERSION}-bin-scala_${SCALA_VERSION}.tgz

# 校验哈希（强烈建议）
wget https://archive.apache.org/dist/flink/flink-${FLINK_VERSION}/flink-${FLINK_VERSION}-bin-scala_${SCALA_VERSION}.tgz.sha512
sha512sum -c flink-${FLINK_VERSION}-bin-scala_${SCALA_VERSION}.tgz.sha512

# 解压并固化目录
tar -xzf flink-${FLINK_VERSION}-bin-scala_${SCALA_VERSION}.tgz
mv flink-${FLINK_VERSION} /opt/flink
chown -R flink:flink /opt/flink
```

> 离线环境：把 tarball 提前拷到 `/opt/`，跳过 wget 即可。

创建专用账号（如未创建）：

```bash
useradd -r -m -d /home/flink -s /bin/bash flink
```

### 4.2 配置 `flink-conf.yaml`

把项目仓库里 `realtime-deploy/flink/flink-conf.yaml` 作为模板，按生产参数修改后
覆盖到 `/opt/flink/conf/flink-conf.yaml`：

```yaml
# JobManager
jobmanager.rpc.address: <jm-host>            # JM 节点的 hostname 或 IP
jobmanager.rpc.port: 6123
jobmanager.bind-host: 0.0.0.0
jobmanager.memory.process.size: 2g
rest.address: <jm-host>
rest.bind-address: 0.0.0.0
rest.port: 8081

# TaskManager
taskmanager.bind-host: 0.0.0.0
taskmanager.host: <tm-host>                  # 每台 TM 改为本机 hostname
taskmanager.memory.process.size: 4g
taskmanager.numberOfTaskSlots: 4             # = 单机 CPU 数 / 2 起步
parallelism.default: 4                       # 与 Kafka 分区数对齐

# Checkpoint / Savepoint：生产必须用共享存储
execution.checkpointing.interval: 60s
execution.checkpointing.timeout: 5min
execution.checkpointing.min-pause: 30s
execution.checkpointing.mode: AT_LEAST_ONCE
state.backend.type: rocksdb
state.checkpoints.dir: file:///data/flink/checkpoints     # ← 生产改成 hdfs:// 或 s3://
state.savepoints.dir: file:///data/flink/savepoints

# 重启策略
restart-strategy.type: fixed-delay
restart-strategy.fixed-delay.attempts: 10
restart-strategy.fixed-delay.delay: 30s

# 日志
env.log.dir: /opt/flink/log
```

> 单机集群只有一台机器：JM/TM 共用同一份 conf 即可。

提前创建 checkpoint / savepoint / log 目录并赋权：

```bash
mkdir -p /data/flink/checkpoints /data/flink/savepoints /opt/flink/log
chown -R flink:flink /data/flink /opt/flink/log
```

### 4.3 配置 worker 节点列表（Standalone 集群）

`/opt/flink/conf/workers`：

```
tm-host-1
tm-host-2
```

`/opt/flink/conf/masters`（HA 关闭时单 JM）：

```
jm-host:8081
```

> 如要 JM HA：参考 Flink 官方 ZooKeeper HA 章节，本最小版本不展开。

### 4.4 配置 SSH 免密（启动脚本依赖）

Flink 自带 `start-cluster.sh` 通过 SSH 拉起远程 TaskManager。
在 JM 节点上以 `flink` 用户执行：

```bash
sudo -u flink ssh-keygen -t rsa -N '' -f ~flink/.ssh/id_rsa
for h in tm-host-1 tm-host-2; do
  sudo -u flink ssh-copy-id flink@$h
done
```

如果不允许 SSH，可以在每台机器上各自起 `taskmanager.sh start`，不依赖 workers 文件。

### 4.5 操作系统层面准备

```bash
# 文件描述符
echo "flink soft nofile 65536" >> /etc/security/limits.conf
echo "flink hard nofile 65536" >> /etc/security/limits.conf

# 端口放行
firewall-cmd --add-port=6123/tcp --permanent   # JM RPC
firewall-cmd --add-port=8081/tcp --permanent   # JM REST/UI
firewall-cmd --add-port=6121-6122/tcp --permanent  # TM data/RPC
firewall-cmd --reload
```

### 4.6 启动集群

```bash
sudo -iu flink
cd /opt/flink

# 一次性启动 JM 与所有 TM（依赖 workers 文件 + SSH 免密）
./bin/start-cluster.sh

# 或分别起：
# 在 JM 节点：
./bin/jobmanager.sh start
# 在每个 TM 节点：
./bin/taskmanager.sh start
```

校验：

```bash
# JM 上看进程
jps | grep -E 'StandaloneSessionClusterEntrypoint|TaskManagerRunner'

# 浏览器访问
curl -fsS http://<jm-host>:8081/overview
# 期望：taskmanagers >= 配置的 TM 数，slots-total 与 slots-available 正确
```

### 4.7 配置 systemd（可选但推荐）

`/etc/systemd/system/flink-jobmanager.service`：

```ini
[Unit]
Description=Flink JobManager
After=network-online.target

[Service]
Type=forking
User=flink
ExecStart=/opt/flink/bin/jobmanager.sh start
ExecStop=/opt/flink/bin/jobmanager.sh stop
LimitNOFILE=65536
Restart=on-failure
RestartSec=10

[Install]
WantedBy=multi-user.target
```

`/etc/systemd/system/flink-taskmanager.service`（每台 TM 节点上部署）：

```ini
[Unit]
Description=Flink TaskManager
After=network-online.target

[Service]
Type=forking
User=flink
ExecStart=/opt/flink/bin/taskmanager.sh start
ExecStop=/opt/flink/bin/taskmanager.sh stop
LimitNOFILE=65536
Restart=on-failure
RestartSec=10

[Install]
WantedBy=multi-user.target
```

启用：

```bash
systemctl daemon-reload
systemctl enable --now flink-jobmanager     # 在 JM 节点
systemctl enable --now flink-taskmanager    # 在每台 TM 节点
systemctl status flink-jobmanager
```

### 4.8 集群运维命令速查

| 操作 | 命令 |
|------|------|
| 启动集群 | `./bin/start-cluster.sh`（JM 节点） |
| 停止集群 | `./bin/stop-cluster.sh` |
| 重启 JM | `systemctl restart flink-jobmanager` |
| 重启 TM | `systemctl restart flink-taskmanager` |
| 查作业 | `./bin/flink list` |
| 看日志 | `tail -f /opt/flink/log/flink-flink-*-*.log` |
| Web UI | `http://<jm-host>:8081` |

### 4.9 集群健康检查清单

部署完 Flink 后逐项确认：

- [ ] `http://<jm-host>:8081/overview` 返回 200
- [ ] `taskmanagers` ≥ 预期数
- [ ] `slots-total` ≥ Kafka 最大分区数
- [ ] `/opt/flink/log/` 下没有持续 ERROR
- [ ] checkpoint 目录可写（先 `flink run` 一个简单作业验证）

## 5. Kafka 接入说明

Kafka 集群由外部业务系统提供，**本系统不部署、不运维 broker**。

需要从对方索取并记录到部署单：

| 项 | 示例 | 用途 |
|----|------|------|
| bootstrap 地址 | `kafka-1.biz:9092,kafka-2.biz:9092` | ingestion 与 Flink 连接入口 |
| topic 列表 | `ods.order_info`、`ods.user_info` | CDC 消息来源 |
| 协议 / 认证 | `SASL_PLAINTEXT` + SCRAM、或纯 PLAINTEXT | 影响 Spring 与 Flink 配置 |
| 消费 ACL | 允许 group `realtime-ingestion-group` 等 | 否则连接成功但拉不到消息 |
| 消息保留时间 | ≥ 7 天 | 满足排障窗口 |
| 分区数 | 6 / 12 等 | 决定本系统并行度上限 |

如果是 SASL：

```yaml
# realtime-ingestion-service application.yml 追加
spring:
  kafka:
    properties:
      security.protocol: SASL_PLAINTEXT
      sasl.mechanism: SCRAM-SHA-256
      sasl.jaas.config: |
        org.apache.kafka.common.security.scram.ScramLoginModule required
        username="${KAFKA_USERNAME}"
        password="${KAFKA_PASSWORD}";
```

Flink 作业则通过 `--key value` 在提交时注入：

```bash
flink run ... \
  --kafka.bootstrap kafka-1.biz:9092,kafka-2.biz:9092 \
  --kafka.security.protocol SASL_PLAINTEXT \
  --kafka.sasl.mechanism SCRAM-SHA-256 \
  --kafka.sasl.jaas.config '...'
```

> 接入前先用 `kafka-console-consumer.sh --bootstrap-server ... --topic ods.order_info --max-messages 1`
> 在部署机本地拉一条消息，确认网络与 ACL 都通了，再启动应用。

## 6. 准备物料

```bash
# 在构建机上一次性产出
mvn clean package -DskipTests

# 产出物清单
realtime-ingestion-service/target/realtime-ingestion-service-1.0.0-SNAPSHOT.jar   → 应用机
realtime-admin-service/target/realtime-admin-service-1.0.0-SNAPSHOT.jar           → 应用机
realtime-flink-jobs/target/realtime-flink-jobs-1.0.0-SNAPSHOT.jar                 → JM 节点（提交机）
realtime-deploy/sql/*.sql                                                         → DBA / 部署机
realtime-deploy/scripts/*.sh                                                      → 部署机
realtime-deploy/flink/flink-conf.yaml                                             → Flink 节点（参考用）
```

## 7. 数据库初始化

### 7.1 申请权限

向 DBA 申请：

```sql
GRANT SELECT, INSERT, UPDATE, DELETE ON realtime_db.* TO 'realtime_user'@'%';
-- 仅初始化或上线变更时临时开放：
-- GRANT CREATE, ALTER, INDEX, DROP ON realtime_db.* TO 'realtime_user'@'%';
FLUSH PRIVILEGES;
```

### 7.2 执行 SQL 脚本

按顺序执行（脚本均带 `IF NOT EXISTS` / `INSERT IGNORE`，重复执行幂等）：

```bash
mysql -h <ob-host> -P 2881 -urealtime_user -p < realtime-deploy/sql/001_init_ods.sql
mysql -h <ob-host> -P 2881 -urealtime_user -p < realtime-deploy/sql/002_init_ads.sql
mysql -h <ob-host> -P 2881 -urealtime_user -p < realtime-deploy/sql/003_init_meta.sql
mysql -h <ob-host> -P 2881 -urealtime_user -p < realtime-deploy/sql/004_init_dead_letter.sql
mysql -h <ob-host> -P 2881 -urealtime_user -p < realtime-deploy/sql/005_init_reconciliation.sql
```

### 7.3 校验

```sql
USE realtime_db;
SHOW TABLES;
-- 应包含：ads_order_city_minute, ods_order_info, ods_user_info,
--        realtime_dead_letter, realtime_job_config, realtime_replay_task,
--        realtime_topic_config

SELECT * FROM realtime_topic_config;
-- 至少有 ods.order_info / ods.user_info 两行
```

## 8. Spring Boot 服务部署

### 8.1 生产环境变量（必须）

```bash
export SPRING_PROFILES_ACTIVE=prod
export DB_URL='jdbc:oceanbase://ob-host:2881/realtime_db?useUnicode=true&characterEncoding=utf8&rewriteBatchedStatements=true'
export DB_USERNAME='realtime_user'
export DB_PASSWORD='<from secret manager>'
export KAFKA_BOOTSTRAP='kafka-1.biz:9092,kafka-2.biz:9092,kafka-3.biz:9092'
export FLINK_REST_URL='http://<jm-host>:8081'
```

> prod profile 不再提供默认值，缺失任何一项启动会立刻失败 —— 这是有意为之。

### 8.2 systemd 单元（推荐）

`/etc/systemd/system/realtime-ingestion.service`：

```ini
[Unit]
Description=Realtime Ingestion Service
After=network-online.target

[Service]
Type=simple
User=realtime
EnvironmentFile=/etc/realtime/ingestion.env
ExecStart=/usr/bin/java -Xms1g -Xmx2g \
    -jar /opt/realtime/realtime-ingestion-service-1.0.0-SNAPSHOT.jar \
    --spring.profiles.active=prod
SuccessExitStatus=143
Restart=always
RestartSec=10
LimitNOFILE=65536

[Install]
WantedBy=multi-user.target
```

`/etc/realtime/ingestion.env`（权限 600）：

```env
DB_URL=jdbc:oceanbase://ob-host:2881/realtime_db?...
DB_USERNAME=realtime_user
DB_PASSWORD=...
KAFKA_BOOTSTRAP=kafka-1.biz:9092,kafka-2.biz:9092,kafka-3.biz:9092
```

启用：

```bash
systemctl daemon-reload
systemctl enable --now realtime-ingestion
systemctl status realtime-ingestion
```

admin-service 同理新建 `realtime-admin.service`，端口 18080。

### 8.3 简单方式：用项目自带脚本

```bash
cd /opt/realtime
SPRING_PROFILES_ACTIVE=prod ./scripts/start-ingestion.sh
SPRING_PROFILES_ACTIVE=prod ./scripts/start-admin.sh
```

脚本会写日志到 `<APP_HOME>/ingestion-service.log` 与 `admin-service.log`。
推荐配 logrotate：

`/etc/logrotate.d/realtime`：

```
/opt/realtime/*.log {
    daily
    rotate 14
    missingok
    compress
    copytruncate
}
```

### 8.4 健康检查

```bash
curl http://<host>:18081/actuator/health
curl http://<host>:18080/actuator/health
```

`status: UP` 即可。

## 9. Flink 作业部署

### 9.1 上传作业 jar

```bash
scp realtime-flink-jobs-1.0.0-SNAPSHOT.jar flink@<jm-host>:/opt/realtime/
```

### 9.2 提交作业

`OrderCityMinuteAggJob`（带独立主类，便于在 Flink Web UI 上识别）：

```bash
sudo -iu flink

/opt/flink/bin/flink run -d \
  -c com.example.realtime.flink.OrderCityMinuteAggJob \
  /opt/realtime/realtime-flink-jobs-1.0.0-SNAPSHOT.jar \
  --kafka.bootstrap kafka-1.biz:9092,kafka-2.biz:9092,kafka-3.biz:9092 \
  --jdbc.url 'jdbc:oceanbase://ob-host:2881/realtime_db?useUnicode=true&characterEncoding=utf8&rewriteBatchedStatements=true' \
  --jdbc.username realtime_user \
  --jdbc.password '<prod>' \
  --checkpoint.interval.ms 60000
```

通用 SQL 作业（无独立主类，按场景目录提交）：

```bash
/opt/flink/bin/flink run -d \
  -c com.example.realtime.flink.GenericSqlJob \
  /opt/realtime/realtime-flink-jobs-1.0.0-SNAPSHOT.jar \
  --sql-dir sql/<scenario> \
  --kafka.bootstrap ... --jdbc.url ... --jdbc.password ...
```

### 9.3 验证

打开 <http://jm-host:8081>：

- **Running Jobs** 应该出现作业名。
- **Checkpoints** 一栏应在 1～2 分钟内出现首次成功 checkpoint。
- 业务发送测试消息后，`ads_order_city_minute` 表应有数据写入。

### 9.4 升级与回滚

升级（保留 state）：

```bash
# 1) 触发 savepoint 并停止
/opt/flink/bin/flink stop \
  --savepointPath file:///data/flink/savepoints \
  <jobId>

# 2) 用新 jar + 同 savepoint 启动
/opt/flink/bin/flink run \
  -s file:///data/flink/savepoints/savepoint-... \
  -c com.example.realtime.flink.OrderCityMinuteAggJob \
  /opt/realtime/realtime-flink-jobs-1.1.0.jar
```

回滚：把上一版 jar 同样命令重新提交（state 兼容性需评估，必要时回退到对应的 savepoint）。

## 10. 启动顺序

为避免启动期相互等待出错，按下列顺序执行：

1. 确认前置条件全部满足（OceanBase / Kafka / Flink 集群可达）
2. 数据库初始化 SQL 已执行
3. 启动 admin-service（不含消费链路，最先起便于查配置）
4. 启动 ingestion-service（开始消费 Kafka 写 ODS）
5. 提交 Flink 作业（开始计算 ADS）
6. 完成健康检查

停止顺序反过来：先停 Flink 作业 → 停 ingestion → 停 admin。

## 11. 配置项清单

| 配置项 | 服务 | 默认 | 说明 |
|--------|------|------|------|
| `spring.profiles.active` | 两个 SB 服务 | `dev` | prod 必须显式指定 |
| `DB_URL` / `DB_USERNAME` / `DB_PASSWORD` | 两个 SB 服务 | 无 | prod profile 必须注入 |
| `KAFKA_BOOTSTRAP` | ingestion | 无 | 由外部 Kafka 团队提供 |
| `FLINK_REST_URL` | admin | 无 | 指向自建 Flink JM |
| `realtime.consumer.topic-pattern` | ingestion | `ods\..*` | 监听的 topic 正则 |
| `realtime.consumer.retry.attempts` | ingestion | `0` | 单条消息重试次数 |
| `realtime.consumer.retry.interval-ms` | ingestion | `1000` | 重试间隔 |
| `realtime.topic-config.refresh-interval-ms` | ingestion | `60000` | topic 配置缓存刷新 |
| `spring.kafka.listener.concurrency` | ingestion | `3` | 同 group 内的并发线程，≤ 分区数 |
| `spring.datasource.hikari.maximum-pool-size` | ingestion | `20` | Hikari 池上限 |
| `--sql-dir` | flink GenericSqlJob | 无 | SQL 场景目录 |
| `taskmanager.numberOfTaskSlots` | Flink | `2` | 单 TM slot 数 |
| `parallelism.default` | Flink | `2` | 默认并行度，对齐 Kafka 分区 |
| `state.checkpoints.dir` | Flink | `file:///tmp/...` | 生产必须改成共享存储 |

## 12. 上线 Checklist

部署前：

- [ ] 前置条件清单（§3）每项已验收
- [ ] `mvn clean package -DskipTests` 通过
- [ ] SQL 文件已在测试环境跑通
- [ ] 所有 prod 环境变量已写入 secret manager 并下发
- [ ] Flink checkpoint 路径存在且 `flink` 账号有写权限
- [ ] Kafka 接入信息已确认，部署机能用 console-consumer 拉到样例消息
- [ ] OceanBase 给应用账号的权限已最小化（默认无 DDL）

上线时：

- [ ] Flink 集群启动并通过健康检查（§4.9）
- [ ] admin-service → ingestion-service → Flink 作业，按顺序启动
- [ ] 各 actuator/health 返回 UP
- [ ] 发送一条测试 CDC 消息，确认 ODS 写入成功
- [ ] 1–2 分钟内 ADS 表产生窗口结果

上线后：

- [ ] 接入监控告警（见 [运维手册](operations-manual.md)）
- [ ] 死信表巡检计划已设置
- [ ] 备份策略覆盖 OceanBase 与 Flink savepoint

## 13. 多环境差异速查

| 项目 | dev | test | prod |
|------|-----|------|------|
| profile | `dev` | `dev` + 参数覆盖 | `prod` |
| 默认连接 | 配置文件内置 | 内置 + 命令行覆盖 | 仅环境变量，无默认 |
| Flink 部署 | 单机 Standalone | Standalone 集群（2~3 TM） | Standalone HA / YARN / K8s |
| Flink 并行度 | 2 | 与分区一致 | 与分区一致，按峰值上调 |
| Checkpoint 路径 | `file:///data/flink/...` | 共享文件系统 | HDFS / 对象存储 |
| 死信告警阈值 | 关闭 | 友情提醒 | 关键告警 |
