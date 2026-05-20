package com.example.realtime.ingestion.service;

import com.example.realtime.common.model.CdcMessage;
import com.example.realtime.common.model.OpType;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;

import java.util.Map;

/**
 * ODS upsert 服务的抽象基类，统一处理 op 分发、参数校验和日志输出。
 *
 * <p>子类只需要描述「目标表怎么写」：</p>
 * <ul>
 *   <li>{@link #tableName()} 仅用于日志展示。</li>
 *   <li>{@link #supportedTable()} 用于消费者按 {@code msg.table} 路由。</li>
 *   <li>{@link #primaryKeyColumn()} 用于在 delete 消息缺主键时进行兜底。</li>
 *   <li>{@link #upsertSql()} / {@link #logicalDeleteSql()} 提供具体 SQL。</li>
 *   <li>{@link #upsertParams(Map, ConsumerRecord)} 把 after Map 摊平为 SQL 参数数组。</li>
 * </ul>
 *
 * <p>这样做的好处是：op 分发逻辑、空指针校验、Kafka 元数据写入只在一处维护，
 * 新增一张 ODS 表只需要写一个子类（约 30 行），不再复制粘贴。</p>
 */
public abstract class AbstractOdsUpsertService implements CdcApplyService {

    /** 子类共用的日志器，绑定到具体子类便于排查。 */
    protected final Logger log = LoggerFactory.getLogger(getClass());

    protected final JdbcTemplate jdbcTemplate;

    protected AbstractOdsUpsertService(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    /** 目标表名，仅用于日志展示。 */
    protected abstract String tableName();

    /** 支持处理的 CDC 消息表名，用于消费者路由（与 CDC 消息中的 {@code table} 字段一致）。 */
    public abstract String supportedTable();

    /** 业务主键列名，仅在 delete 兜底取主键时使用。 */
    protected abstract String primaryKeyColumn();

    /** upsert 语句，要求形如 {@code INSERT ... ON DUPLICATE KEY UPDATE ...}。 */
    protected abstract String upsertSql();

    /** 逻辑删除语句，要求 WHERE 条件使用主键列。 */
    protected abstract String logicalDeleteSql();

    /**
     * 将 after 数据 + Kafka 元数据展开为 upsert SQL 的参数数组，
     * 顺序必须与 {@link #upsertSql()} 中 {@code ?} 的位置一致。
     */
    protected abstract Object[] upsertParams(Map<String, Object> after,
                                             ConsumerRecord<String, String> record);

    @Override
    public final void apply(CdcMessage<Map<String, Object>> msg, ConsumerRecord<String, String> record) {
        if (msg == null) {
            throw new IllegalArgumentException("非法 CDC 消息：消息为空");
        }
        OpType op = OpType.fromCode(msg.getOp());
        if (op == null) {
            throw new IllegalArgumentException("不支持的 op 类型: " + msg.getOp());
        }

        if (op.isDelete()) {
            doLogicalDelete(msg, record);
        } else if (op.isUpsert()) {
            doUpsert(msg, record);
        } else {
            // 理论上 fromCode 已覆盖全部枚举，这里仅为防御
            throw new IllegalStateException("未实现的 op 处理: " + op);
        }
    }

    private void doUpsert(CdcMessage<Map<String, Object>> msg, ConsumerRecord<String, String> record) {
        Map<String, Object> after = msg.getAfter();
        if (after == null) {
            throw new IllegalArgumentException("after 数据为空，op=" + msg.getOp());
        }
        int rows = jdbcTemplate.update(upsertSql(), upsertParams(after, record));
        if (log.isDebugEnabled()) {
            log.debug("upsert {} pk={} 影响行数={}",
                    tableName(), after.get(primaryKeyColumn()), rows);
        }
    }

    private void doLogicalDelete(CdcMessage<Map<String, Object>> msg, ConsumerRecord<String, String> record) {
        Object pk = extractPk(msg);
        if (pk == null) {
            throw new IllegalArgumentException("delete 消息缺少 " + primaryKeyColumn());
        }
        int rows = jdbcTemplate.update(logicalDeleteSql(),
                record.topic(), record.partition(), record.offset(), pk);
        if (log.isDebugEnabled()) {
            log.debug("逻辑删除 {} pk={} 影响行数={}", tableName(), pk, rows);
        }
    }

    /**
     * 从 CDC 消息的 pk / before / after 中按优先级提取主键值。
     */
    private Object extractPk(CdcMessage<Map<String, Object>> msg) {
        String pkCol = primaryKeyColumn();
        if (msg.getPk() != null && msg.getPk().get(pkCol) != null) {
            return msg.getPk().get(pkCol);
        }
        if (msg.getBefore() != null && msg.getBefore().get(pkCol) != null) {
            return msg.getBefore().get(pkCol);
        }
        if (msg.getAfter() != null && msg.getAfter().get(pkCol) != null) {
            return msg.getAfter().get(pkCol);
        }
        return null;
    }
}
