-- ============================================================================
-- ODS 层初始化脚本（OceanBase MySQL 模式）
-- 需要使用对 realtime_db 库有 DDL 权限的账号执行。
-- ============================================================================

CREATE DATABASE IF NOT EXISTS realtime_db DEFAULT CHARACTER SET utf8mb4;

USE realtime_db;

-- 订单 ODS 表
CREATE TABLE IF NOT EXISTS ods_order_info (
    order_id        VARCHAR(64) NOT NULL,
    user_id         VARCHAR(64),
    goods_id        VARCHAR(64),
    amount          DECIMAL(18, 2),
    status          VARCHAR(32),
    city            VARCHAR(64),
    event_time      DATETIME,
    update_time     DATETIME,
    is_deleted      TINYINT DEFAULT 0,
    kafka_topic     VARCHAR(128),
    kafka_partition INT,
    kafka_offset    BIGINT,
    sync_time       DATETIME DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (order_id),
    KEY idx_event_time (event_time),
    KEY idx_user_id (user_id),
    KEY idx_goods_id (goods_id)
);

-- 用户 ODS 表
CREATE TABLE IF NOT EXISTS ods_user_info (
    user_id         VARCHAR(64) NOT NULL,
    user_name       VARCHAR(128),
    city            VARCHAR(64),
    user_level      VARCHAR(32),
    update_time     DATETIME,
    is_deleted      TINYINT DEFAULT 0,
    kafka_topic     VARCHAR(128),
    kafka_partition INT,
    kafka_offset    BIGINT,
    sync_time       DATETIME DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (user_id)
);

-- 商品 ODS 表（多 ODS 关联场景所需的维表镜像）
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
    PRIMARY KEY (goods_id),
    KEY idx_category (category)
);
