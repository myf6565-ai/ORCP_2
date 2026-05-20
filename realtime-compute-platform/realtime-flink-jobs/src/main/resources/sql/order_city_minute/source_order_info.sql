-- ods.order_info 的 Kafka source 表
--
-- 上游消息使用标准 CDC 信封（table / op / before / after），第一版仅消费 after
-- 字段，因此这里直接以扁平 schema 暴露字段，并使用宽松的 json 格式忽略解析错误。
--
-- 连接相关参数全部以 ${...} 占位符给出，由作业主类在加载时通过 ParameterTool
-- 注入，从而实现一份 SQL 多环境复用。

CREATE TABLE kafka_order_info (
    order_id     STRING,
    user_id      STRING,
    amount       DECIMAL(18, 2),
    status       STRING,
    city         STRING,
    event_time   TIMESTAMP(3),
    update_time  TIMESTAMP(3),
    kafka_ts     TIMESTAMP_LTZ(3) METADATA FROM 'timestamp',
    WATERMARK FOR event_time AS event_time - INTERVAL '${order.watermark.delay}' SECOND
) WITH (
    'connector'                       = 'kafka',
    'topic'                           = '${kafka.topic.order}',
    'properties.bootstrap.servers'    = '${kafka.bootstrap}',
    'properties.group.id'             = '${kafka.group.order}',
    'scan.startup.mode'               = '${kafka.startup.mode}',
    'format'                          = 'json',
    'json.ignore-parse-errors'        = 'true',
    'json.fail-on-missing-field'      = 'false'
);
