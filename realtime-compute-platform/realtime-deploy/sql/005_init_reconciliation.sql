-- ============================================================================
-- 关键指标对账：结果落库表。
--
-- 对账原则：
--   1) ODS vs 上游：以 ODS 表的 (kafka_topic, kafka_partition) 为口径，
--      统计 max(kafka_offset) - min(kafka_offset) + 1 作为「ODS 落库的消息数」，
--      与上游 Kafka 区间内的消息条数比对（外层 worker 通过 Kafka end-offset
--      与 begin-offset 取差作为上游条数）。
--   2) ADS vs ODS：把 ADS 关键指标的口径在 ODS 端再聚合一次，按 (stat_minute, ...)
--      逐行比对。
--
-- 所有结果统一落到 realtime_reconciliation_result，便于 UI 展示与告警。
-- ============================================================================

USE realtime_db;

-- 对账结果表
-- 一行 = 一次对账动作（一个口径下的一个时间分片）
CREATE TABLE IF NOT EXISTS realtime_reconciliation_result (
    id            BIGINT       NOT NULL AUTO_INCREMENT,
    -- 对账类型：ODS_VS_UPSTREAM / ADS_VS_ODS
    recon_type    VARCHAR(32)  NOT NULL,
    -- 被对账的目标表 / 场景标识
    target_name   VARCHAR(128) NOT NULL,
    -- 时间分片标识：对 ADS 通常是 stat_minute；对 ODS 通常是 (topic, partition)
    bucket_key    VARCHAR(256) NOT NULL,
    -- 期望值（来自上游 / ODS 重新聚合）
    expected_count BIGINT,
    -- 实际值（来自 ODS / ADS）
    actual_count   BIGINT,
    -- 期望金额（仅 ADS 对账有意义；ODS 对账留空）
    expected_amount DECIMAL(20, 2),
    actual_amount   DECIMAL(20, 2),
    -- 差异（actual - expected），便于排序展示
    diff_count     BIGINT,
    diff_amount    DECIMAL(20, 2),
    -- 是否通过（diff 在阈值内）
    passed         TINYINT  DEFAULT 1,
    error_msg      TEXT,
    create_time    DATETIME DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (id),
    KEY idx_type_target_time (recon_type, target_name, create_time),
    KEY idx_passed (passed)
);
