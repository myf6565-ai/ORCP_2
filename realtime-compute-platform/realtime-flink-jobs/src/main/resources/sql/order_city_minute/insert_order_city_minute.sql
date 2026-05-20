-- 1 分钟滚动窗口聚合：按城市统计订单数、支付订单数、支付金额。
-- 城市优先取自用户维表，无匹配时回退到订单自身的 city 字段。

INSERT INTO ads_order_city_minute
SELECT
    TUMBLE_START(o.event_time, INTERVAL '1' MINUTE)                                AS stat_minute,
    COALESCE(u.city, o.city)                                                       AS city,
    COUNT(*)                                                                       AS order_count,
    SUM(CASE WHEN o.status = 'PAYED' THEN 1 ELSE 0 END)                            AS pay_order_count,
    SUM(CASE WHEN o.status = 'PAYED' THEN o.amount ELSE CAST(0 AS DECIMAL(18,2)) END) AS pay_amount,
    CURRENT_TIMESTAMP                                                              AS update_time
FROM kafka_order_info AS o
LEFT JOIN kafka_user_info AS u
    ON o.user_id = u.user_id
GROUP BY
    TUMBLE(o.event_time, INTERVAL '1' MINUTE),
    COALESCE(u.city, o.city);
