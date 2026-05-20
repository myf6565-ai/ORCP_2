-- 多 ODS 关联场景：订单事件流（带 watermark）
-- 字段集只包含本场景需要的列；无关字段不要照搬，可降低 state 与序列化开销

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
