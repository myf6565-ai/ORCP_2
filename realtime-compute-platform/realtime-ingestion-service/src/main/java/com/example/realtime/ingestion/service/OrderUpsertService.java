package com.example.realtime.ingestion.service;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.util.Map;

/**
 * 将来自 {@code ods.order_info} topic 的 CDC 消息落地到 {@code ods_order_info} 表。
 *
 * <p>op 分发、参数校验、Kafka 元数据写入等通用逻辑由 {@link AbstractOdsUpsertService}
 * 提供，本类只关心字段顺序与 SQL 语句。</p>
 */
@Service
public class OrderUpsertService extends AbstractOdsUpsertService {

    /** Upsert SQL：基于主键幂等写入，重复消费不会产生脏数据。 */
    private static final String UPSERT_SQL =
            "INSERT INTO ods_order_info " +
                    "(order_id, user_id, goods_id, amount, status, city, event_time, update_time, " +
                    " is_deleted, kafka_topic, kafka_partition, kafka_offset, sync_time) " +
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?, NOW()) " +
                    "ON DUPLICATE KEY UPDATE " +
                    " user_id = VALUES(user_id), " +
                    " goods_id = VALUES(goods_id), " +
                    " amount = VALUES(amount), " +
                    " status = VALUES(status), " +
                    " city = VALUES(city), " +
                    " event_time = VALUES(event_time), " +
                    " update_time = VALUES(update_time), " +
                    " is_deleted = 0, " +
                    " kafka_topic = VALUES(kafka_topic), " +
                    " kafka_partition = VALUES(kafka_partition), " +
                    " kafka_offset = VALUES(kafka_offset), " +
                    " sync_time = NOW()";

    /** 逻辑删除 SQL。 */
    private static final String LOGICAL_DELETE_SQL =
            "UPDATE ods_order_info " +
                    "SET is_deleted = 1, kafka_topic = ?, kafka_partition = ?, kafka_offset = ?, sync_time = NOW() " +
                    "WHERE order_id = ?";

    public OrderUpsertService(JdbcTemplate jdbcTemplate) {
        super(jdbcTemplate);
    }

    @Override
    protected String tableName() {
        return "ods_order_info";
    }

    @Override
    public String supportedTable() {
        return "order_info";
    }

    @Override
    protected String primaryKeyColumn() {
        return "order_id";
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
                after.get("order_id"),
                after.get("user_id"),
                after.get("goods_id"),
                after.get("amount"),
                after.get("status"),
                after.get("city"),
                after.get("event_time"),
                after.get("update_time"),
                record.topic(),
                record.partition(),
                record.offset()
        };
    }
}
