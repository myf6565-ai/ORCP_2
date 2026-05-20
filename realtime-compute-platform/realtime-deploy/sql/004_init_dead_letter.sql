-- ============================================================================
-- realtime-ingestion-service 使用的死信表与重放任务表。
-- ============================================================================

USE realtime_db;

-- 死信表：存放消费失败的 Kafka 消息及错误信息
CREATE TABLE IF NOT EXISTS realtime_dead_letter (
    id            BIGINT       NOT NULL AUTO_INCREMENT,
    topic         VARCHAR(128),
    partition_id  INT,
    offset_id     BIGINT,
    message_key   VARCHAR(512),
    message_body  TEXT,
    error_type    VARCHAR(128),
    error_msg     TEXT,
    status        VARCHAR(32) DEFAULT 'NEW',
    create_time   DATETIME DEFAULT CURRENT_TIMESTAMP,
    update_time   DATETIME DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (id),
    KEY idx_status (status),
    KEY idx_topic_offset (topic, partition_id, offset_id)
);

-- 重放任务表：记录人工触发或自动生成的 Kafka 重放任务
-- worker 会按 status='NEW' 抢占任务并执行重放，结束后置为 DONE / FAILED
CREATE TABLE IF NOT EXISTS realtime_replay_task (
    id            BIGINT       NOT NULL AUTO_INCREMENT,
    topic         VARCHAR(128) NOT NULL,
    partition_id  INT          NOT NULL,
    start_offset  BIGINT       NOT NULL,
    end_offset    BIGINT       NOT NULL,
    status        VARCHAR(32) DEFAULT 'NEW',
    attempts      INT         DEFAULT 0,
    error_msg     TEXT,
    create_time   DATETIME DEFAULT CURRENT_TIMESTAMP,
    update_time   DATETIME DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (id),
    KEY idx_status (status)
);
