-- ods.user_info 的 Kafka source 表
--
-- 作为维表使用，用于把订单事件中的 user_id 关联到最新的城市 / 用户等级。

CREATE TABLE kafka_user_info (
    user_id      STRING,
    user_name    STRING,
    city         STRING,
    user_level   STRING,
    update_time  TIMESTAMP(3)
) WITH (
    'connector'                       = 'kafka',
    'topic'                           = '${kafka.topic.user}',
    'properties.bootstrap.servers'    = '${kafka.bootstrap}',
    'properties.group.id'             = '${kafka.group.user}',
    'scan.startup.mode'               = '${kafka.startup.mode}',
    'format'                          = 'json',
    'json.ignore-parse-errors'        = 'true',
    'json.fail-on-missing-field'      = 'false'
);
