package com.example.realtime.ingestion.service;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.util.Map;

/**
 * 将来自 {@code ods.user_info} topic 的 CDC 消息落地到 {@code ods_user_info} 表。
 */
@Service
public class UserUpsertService extends AbstractOdsUpsertService {

    /** 用户表 upsert SQL。 */
    private static final String UPSERT_SQL =
            "INSERT INTO ods_user_info " +
                    "(user_id, user_name, city, user_level, update_time, " +
                    " is_deleted, kafka_topic, kafka_partition, kafka_offset, sync_time) " +
                    "VALUES (?, ?, ?, ?, ?, 0, ?, ?, ?, NOW()) " +
                    "ON DUPLICATE KEY UPDATE " +
                    " user_name = VALUES(user_name), " +
                    " city = VALUES(city), " +
                    " user_level = VALUES(user_level), " +
                    " update_time = VALUES(update_time), " +
                    " is_deleted = 0, " +
                    " kafka_topic = VALUES(kafka_topic), " +
                    " kafka_partition = VALUES(kafka_partition), " +
                    " kafka_offset = VALUES(kafka_offset), " +
                    " sync_time = NOW()";

    /** 用户表逻辑删除 SQL。 */
    private static final String LOGICAL_DELETE_SQL =
            "UPDATE ods_user_info " +
                    "SET is_deleted = 1, kafka_topic = ?, kafka_partition = ?, kafka_offset = ?, sync_time = NOW() " +
                    "WHERE user_id = ?";

    public UserUpsertService(JdbcTemplate jdbcTemplate) {
        super(jdbcTemplate);
    }

    @Override
    protected String tableName() {
        return "ods_user_info";
    }

    @Override
    public String supportedTable() {
        return "user_info";
    }

    @Override
    protected String primaryKeyColumn() {
        return "user_id";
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
                after.get("user_id"),
                after.get("user_name"),
                after.get("city"),
                after.get("user_level"),
                after.get("update_time"),
                record.topic(),
                record.partition(),
                record.offset()
        };
    }
}
