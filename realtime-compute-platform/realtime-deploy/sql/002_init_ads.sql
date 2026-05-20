-- ============================================================================
-- ADS 层初始化脚本：Flink SQL 作业产出的结果表。
-- ============================================================================

USE realtime_db;

-- 城市分钟级订单指标表
CREATE TABLE IF NOT EXISTS ads_order_city_minute (
    stat_minute      DATETIME       NOT NULL,
    city             VARCHAR(64)    NOT NULL,
    order_count      BIGINT,
    pay_order_count  BIGINT,
    pay_amount       DECIMAL(18, 2),
    update_time      DATETIME DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (stat_minute, city)
);

-- VIP 用户支付订单分钟级、按城市 + 类目聚合（多 ODS 关联场景结果表）
CREATE TABLE IF NOT EXISTS ads_vip_pay_city_minute (
    stat_minute     DATETIME      NOT NULL,
    city            VARCHAR(64)   NOT NULL,
    category        VARCHAR(64)   NOT NULL,
    pay_order_count BIGINT,
    pay_amount      DECIMAL(18, 2),
    update_time     DATETIME DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (stat_minute, city, category)
);
