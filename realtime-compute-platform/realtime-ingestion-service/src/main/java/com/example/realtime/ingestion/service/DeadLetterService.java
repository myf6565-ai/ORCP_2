package com.example.realtime.ingestion.service;

import com.example.realtime.common.model.DeadLetter;
import com.example.realtime.ingestion.mapper.DeadLetterMapper;
import com.example.realtime.ingestion.repository.DeadLetterRepository;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.List;

/**
 * 死信服务：将处理失败的 Kafka 消息持久化，便于后续排查和重放。
 *
 * <p>写路径继续走 {@link DeadLetterRepository}（JdbcTemplate，性能与显式 SQL），
 * 查询和状态变更走 {@link DeadLetterMapper}（MyBatis，便于扩展查询条件）。</p>
 */
@Service
public class DeadLetterService {

    private static final Logger log = LoggerFactory.getLogger(DeadLetterService.class);

    private final DeadLetterRepository deadLetterRepository;
    private final DeadLetterMapper deadLetterMapper;

    public DeadLetterService(DeadLetterRepository deadLetterRepository,
                             DeadLetterMapper deadLetterMapper) {
        this.deadLetterRepository = deadLetterRepository;
        this.deadLetterMapper = deadLetterMapper;
    }

    /**
     * 保存一条死信记录。
     *
     * <p>持久化失败时仅打印错误日志，不再向上抛出，避免覆盖原始异常。</p>
     */
    public void save(ConsumerRecord<String, String> record, Exception ex) {
        try {
            deadLetterRepository.insert(
                    record.topic(),
                    record.partition(),
                    record.offset(),
                    record.key(),
                    record.value(),
                    ex.getClass().getName(),
                    safeMessage(ex));
            log.warn("已记录死信 topic={} partition={} offset={} 错误={}",
                    record.topic(), record.partition(), record.offset(), ex.toString());
        } catch (Exception persistEx) {
            log.error("写入死信失败 topic={} partition={} offset={}",
                    record.topic(), record.partition(), record.offset(), persistEx);
        }
    }

    /** 分页查询死信记录。 */
    public List<DeadLetter> query(String status, int page, int pageSize) {
        int safePage = page < 1 ? 1 : page;
        int safeSize = pageSize < 1 ? 20 : Math.min(pageSize, 200);
        int offset = (safePage - 1) * safeSize;
        if (status == null || status.isEmpty()) {
            return deadLetterMapper.queryAll(safeSize, offset);
        }
        return deadLetterMapper.queryByStatus(status, safeSize, offset);
    }

    /** 更新死信记录状态。 */
    public int updateStatus(long id, String status) {
        return deadLetterMapper.updateStatus(id, status);
    }

    private static String safeMessage(Exception ex) {
        String msg = ex.getMessage();
        if (msg == null) {
            return ex.getClass().getName();
        }
        return msg.length() > 4000 ? msg.substring(0, 4000) : msg;
    }
}
