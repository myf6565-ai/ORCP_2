-- 多 ODS 关联场景：商品维度（lookup join 模式）
-- 使用 upsert-kafka 让 Flink 自动维护一份按 goods_id 主键的最新视图
-- 上游 ods.goods_info 必须以 goods_id 作 Kafka key 才能被 upsert-kafka 解析

CREATE TABLE kafka_goods_info_v1 (
    goods_id    STRING,
    category    STRING,
    is_deleted  INT,
    update_time TIMESTAMP(3),
    PRIMARY KEY (goods_id) NOT ENFORCED
) WITH (
    'connector'                       = 'upsert-kafka',
    'topic'                           = '${kafka.topic.goods}',
    'properties.bootstrap.servers'    = '${kafka.bootstrap}',
    'properties.group.id'             = '${kafka.group.vip_pay_goods}',
    'key.format'                      = 'json',
    'value.format'                    = 'json',
    'value.json.ignore-parse-errors'  = 'true'
);
