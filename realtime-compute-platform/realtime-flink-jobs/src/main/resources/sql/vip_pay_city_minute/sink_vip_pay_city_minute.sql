-- 多 ODS 关联场景：JDBC sink，按 (stat_minute, city, category) 三列主键 upsert

CREATE TABLE ads_vip_pay_city_minute (
    stat_minute     TIMESTAMP(3),
    city            STRING,
    category        STRING,
    pay_order_count BIGINT,
    pay_amount      DECIMAL(18, 2),
    update_time     TIMESTAMP(3),
    PRIMARY KEY (stat_minute, city, category) NOT ENFORCED
) WITH (
    'connector'                  = 'jdbc',
    'url'                        = '${jdbc.url}',
    'table-name'                 = 'ads_vip_pay_city_minute',
    'username'                   = '${jdbc.username}',
    'password'                   = '${jdbc.password}',
    'driver'                     = '${jdbc.driver}',
    'sink.buffer-flush.max-rows' = '${jdbc.flush.rows}',
    'sink.buffer-flush.interval' = '${jdbc.flush.interval}',
    'sink.max-retries'           = '${jdbc.max.retries}'
);
