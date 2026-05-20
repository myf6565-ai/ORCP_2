-- ============================================================================
-- realtime-admin-service 使用的元数据表。
-- ============================================================================

USE realtime_db;

-- topic 配置表
CREATE TABLE IF NOT EXISTS realtime_topic_config (
    id           BIGINT       NOT NULL AUTO_INCREMENT,
    topic_name   VARCHAR(128) NOT NULL,
    table_name   VARCHAR(128) NOT NULL,
    pk_column    VARCHAR(128) NOT NULL,
    enabled      TINYINT  DEFAULT 1,
    create_time  DATETIME DEFAULT CURRENT_TIMESTAMP,
    update_time  DATETIME DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (id),
    UNIQUE KEY uk_topic_name (topic_name)
);

-- Flink job 配置表（admin-service 统一作业管理使用）
-- 一行 = 一个可独立提交 / 启停的 Flink 作业
CREATE TABLE IF NOT EXISTS realtime_job_config (
    id              BIGINT       NOT NULL AUTO_INCREMENT,
    job_name        VARCHAR(128) NOT NULL,           -- 作业唯一名（与 Flink Web UI 的作业名一致）
    job_class       VARCHAR(256) NOT NULL,           -- main class 全限定名
    jar_path        VARCHAR(512),                    -- 应用机本地 jar 路径（admin 上传时使用）
    program_args    TEXT,                            -- 启动参数，例如 --sql-dir sql/xxx --kafka.bootstrap ...
    parallelism     INT          DEFAULT 0,          -- 0 表示用集群默认并行度
    savepoint_dir   VARCHAR(512),                    -- 触发 savepoint 时的存放目录
    flink_jar_id    VARCHAR(64),                     -- 上传到 Flink 后的 jarId（cache，flink stop 后会失效）
    last_job_id     VARCHAR(64),                     -- 最近一次提交的 Flink jobId（便于 stop / cancel）
    enabled         TINYINT      DEFAULT 1,          -- 是否允许通过 admin 接口启动
    create_time     DATETIME DEFAULT CURRENT_TIMESTAMP,
    update_time     DATETIME DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (id),
    UNIQUE KEY uk_job_name (job_name)
);

-- 初始化种子数据，便于 admin 接口在首次启动时就能返回内容
INSERT IGNORE INTO realtime_topic_config (topic_name, table_name, pk_column)
VALUES
    ('ods.order_info', 'ods_order_info', 'order_id'),
    ('ods.user_info',  'ods_user_info',  'user_id');

INSERT IGNORE INTO realtime_job_config (job_name, job_class, jar_path, program_args)
VALUES
    ('order_city_minute_agg',
     'com.example.realtime.flink.OrderCityMinuteAggJob',
     '/opt/realtime/realtime-flink-jobs-1.0.0-SNAPSHOT.jar',
     NULL);

-- 多 ODS 关联场景需要的商品 topic 元数据
INSERT IGNORE INTO realtime_topic_config (topic_name, table_name, pk_column)
VALUES ('ods.goods_info', 'ods_goods_info', 'goods_id');

-- 注册多 ODS 关联场景作业
INSERT IGNORE INTO realtime_job_config (job_name, job_class, jar_path, program_args)
VALUES
    ('vip_pay_city_minute_agg',
     'com.example.realtime.flink.VipPayCityMinuteAggJob',
     '/opt/realtime/realtime-flink-jobs-1.0.0-SNAPSHOT.jar',
     NULL);
