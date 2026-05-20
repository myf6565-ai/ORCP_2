-- ads_order_city_minute 的 JDBC sink 表
--
-- PRIMARY KEY 子句让 JDBC 连接器进入 upsert 模式，按主键 (stat_minute, city)
-- 写入 OceanBase，从而保证窗口结果可重算且不会产生重复行。

CREATE TABLE ads_order_city_minute (
    stat_minute      TIMESTAMP(3),
    city             STRING,
    order_count      BIGINT,
    pay_order_count  BIGINT,
    pay_amount       DECIMAL(18, 2),
    update_time      TIMESTAMP(3),
    PRIMARY KEY (stat_minute, city) NOT ENFORCED
) WITH (
    'connector'                  = 'jdbc',
    'url'                        = '${jdbc.url}',
    'table-name'                 = 'ads_order_city_minute',
    'username'                   = '${jdbc.username}',
    'password'                   = '${jdbc.password}',
    'driver'                     = '${jdbc.driver}',
    'sink.buffer-flush.max-rows' = '${jdbc.flush.rows}',
    'sink.buffer-flush.interval' = '${jdbc.flush.interval}',
    'sink.max-retries'           = '${jdbc.max.retries}'
);
