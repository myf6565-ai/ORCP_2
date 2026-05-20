-- 多 ODS 关联场景：用户维度事件流（与订单做 interval JOIN）
-- 上游 user_info 主要变化是 city / level，频率远低于订单，watermark 容忍可放大

CREATE TABLE kafka_user_info_v1 (
    user_id     STRING,
    user_level  STRING,
    city        STRING,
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
