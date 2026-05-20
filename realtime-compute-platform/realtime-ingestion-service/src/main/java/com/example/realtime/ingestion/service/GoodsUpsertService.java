package com.example.realtime.ingestion.service;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.util.Map;

/**
 * 将来自 {@code ods.goods_info} topic 的 CDC 消息落地到 {@code ods_goods_info} 表。
 *
 * <p>本类作为「多 ODS 关联聚合场景」（订单 × 用户 × 商品）的维度数据源之一，
 * 与 {@code OrderUpsertService} / {@code UserUpsertService} 一起构成完整链路。</p>
 */
@Service
public class GoodsUpsertService extends AbstractOdsUpsertService {

    /** 商品表 upsert SQL。 */
    private static final String UPSERT_SQL =
            "INSERT INTO ods_goods_info " +
                    "(goods_id, goods_name, category, price, update_time, " +
                    " is_deleted, kafka_topic, kafka_partition, kafka_offset, sync_time) " +
                    "VALUES (?, ?, ?, ?, ?, 0, ?, ?, ?, NOW()) " +
                    "ON DUPLICATE KEY UPDATE " +
                    " goods_name = VALUES(goods_name), " +
                    " category = VALUES(category), " +
                    " price = VALUES(price), " +
                    " update_time = VALUES(update_time), " +
                    " is_deleted = 0, " +
                    " kafka_topic = VALUES(kafka_topic), " +
                    " kafka_partition = VALUES(kafka_partition), " +
                    " kafka_offset = VALUES(kafka_offset), " +
                    " sync_time = NOW()";

    /** 商品表逻辑删除 SQL。 */
    private static final String LOGICAL_DELETE_SQL =
            "UPDATE ods_goods_info " +
                    "SET is_deleted = 1, kafka_topic = ?, kafka_partition = ?, kafka_offset = ?, sync_time = NOW() " +
                    "WHERE goods_id = ?";

    public GoodsUpsertService(JdbcTemplate jdbcTemplate) {
        super(jdbcTemplate);
    }

    @Override
    protected String tableName() {
        return "ods_goods_info";
    }

    @Override
    public String supportedTable() {
        return "goods_info";
    }

    @Override
    protected String primaryKeyColumn() {
        return "goods_id";
    }

    @Override
    protected String upsertSql() {
        return UPSERT_SQL;
    }

    @Override
    protected String logicalDeleteSql() {
        return LOGICAL_DELETE_SQL;
    }

    @Override
    protected Object[] upsertParams(Map<String, Object> after, ConsumerRecord<String, String> record) {
        return new Object[]{
                after.get("goods_id"),
                after.get("goods_name"),
                after.get("category"),
                after.get("price"),
                after.get("update_time"),
                record.topic(),
                record.partition(),
                record.offset()
        };
    }
}
