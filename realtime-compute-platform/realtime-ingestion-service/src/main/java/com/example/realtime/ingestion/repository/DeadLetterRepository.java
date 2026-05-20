package com.example.realtime.ingestion.repository;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

/**
 * 死信表的写入路径。
 *
 * <p>死信写入位于消费热路径上，使用 {@link JdbcTemplate} 直接执行参数化 SQL，
 * 避免 MyBatis 解析开销与额外的 SqlSession 生命周期管理。查询与按主键状态更新
 * 走 {@link com.example.realtime.ingestion.mapper.DeadLetterMapper}。</p>
 */
@Repository
public class DeadLetterRepository {

    private static final String INSERT_SQL =
            "INSERT INTO realtime_dead_letter " +
                    "(topic, partition_id, offset_id, message_key, message_body, error_type, error_msg, " +
                    " status, create_time, update_time) " +
                    "VALUES (?, ?, ?, ?, ?, ?, ?, 'NEW', NOW(), NOW())";

    /** 重放成功后批量回写死信状态。 */
    private static final String MARK_PROCESSED_SQL =
            "UPDATE realtime_dead_letter SET status = 'PROCESSED', update_time = NOW() " +
                    "WHERE topic = ? AND partition_id = ? AND offset_id BETWEEN ? AND ? AND status = 'NEW'";

    private final JdbcTemplate jdbcTemplate;

    public DeadLetterRepository(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    /**
     * 写入一条死信记录。
     */
    public int insert(String topic, int partitionId, long offsetId, String key, String body,
                      String errorType, String errorMsg) {
        return jdbcTemplate.update(INSERT_SQL,
                topic, partitionId, offsetId, key, body, errorType, errorMsg);
    }

    /**
     * 重放任务成功结束后，把对应区间内仍为 NEW 的死信置为 PROCESSED。
     */
    public int markProcessedByRange(String topic, int partitionId, long startOffset, long endOffset) {
        return jdbcTemplate.update(MARK_PROCESSED_SQL, topic, partitionId, startOffset, endOffset);
    }
}
