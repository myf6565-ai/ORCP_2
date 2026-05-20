-- 多 ODS 关联场景：订单 × 用户 interval JOIN + 商品 lookup JOIN，
-- 1 分钟滚动窗口聚合 VIP 用户支付订单的 (城市, 类目) 维度

INSERT INTO ads_vip_pay_city_minute
SELECT
    TUMBLE_START(o.event_time, INTERVAL '1' MINUTE) AS stat_minute,
    COALESCE(u.city, o.city)                        AS city,
    g.category                                      AS category,
    COUNT(*)                                        AS pay_order_count,
    SUM(o.amount)                                   AS pay_amount,
    CURRENT_TIMESTAMP                               AS update_time
FROM kafka_order_info_v1 AS o
JOIN kafka_user_info_v1  AS u
       ON o.user_id = u.user_id
      AND o.event_time BETWEEN u.update_time - INTERVAL '1' HOUR
                           AND u.update_time + INTERVAL '1' HOUR
LEFT JOIN kafka_goods_info_v1 FOR SYSTEM_TIME AS OF o.event_time AS g
       ON o.goods_id = g.goods_id
WHERE o.status = 'PAYED'
  AND o.is_deleted = 0
  AND u.user_level = 'VIP'
  AND u.is_deleted = 0
  AND (g.is_deleted IS NULL OR g.is_deleted = 0)
GROUP BY
    TUMBLE(o.event_time, INTERVAL '1' MINUTE),
    COALESCE(u.city, o.city),
    g.category;
