package com.example.realtime.ingestion.replay;

import com.example.realtime.common.model.ReplayTask;
import com.example.realtime.common.model.ReplayTaskStatus;
import com.example.realtime.ingestion.mapper.ReplayTaskMapper;
import com.example.realtime.ingestion.repository.DeadLetterRepository;
import com.example.realtime.ingestion.service.CdcDispatchService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Properties;
/**
 * 死信重放 worker。
 *
 * <p>定时扫描 {@code realtime_replay_task} 中状态为 {@code NEW} 的任务，
 * 抢占（NEW→RUNNING）后用独立的 {@link KafkaConsumer} 按
 * {@code (topic, partition, [startOffset, endOffset])} 直接拉取消息，
 * 交给 {@link CdcDispatchService} 复用主链路的 ODS 落库逻辑。
 * 完整重放后把对应区间的死信记录置为 PROCESSED。</p>
 *
 * <p>失败策略：</p>
 * <ul>
 *   <li>消息处理异常（解析失败、未注册表等）：不重新入死信，直接判定任务 FAILED，
 *       人工调用 reset 接口或修复后再重试。</li>
 *   <li>Kafka 连接异常 / 中途中断：任务 FAILED，可 reset 重试。</li>
 *   <li>重试次数受 {@code attempts} 字段约束，超过上限保持 FAILED 不再自动恢复。</li>
 * </ul>
 *
 * <p>使用独立 {@link KafkaConsumer} 而非 Spring Kafka container 是为了：
 * 不影响主消费组的 offset，重放过程对生产链路完全透明。</p>
 */
@Component
public class ReplayWorker {

    private static final Logger log = LoggerFactory.getLogger(ReplayWorker.class);

    /** 重放任务专用消费组前缀，避免与 ingestion-service 主消费组冲突。 */
    private static final String REPLAY_GROUP_PREFIX = "realtime-replay-";

    /** Kafka poll 超时。 */
    private static final Duration POLL_TIMEOUT = Duration.ofSeconds(2);

    /** 单次轮询无消息时连续允许的空 poll 次数（避免 Kafka 端 lag 但 producer 没刷新时永远拉不到）。 */
    private static final int EMPTY_POLL_LIMIT = 5;

    private final ReplayTaskMapper replayTaskMapper;
    private final DeadLetterRepository deadLetterRepository;
    private final CdcDispatchService dispatchService;
    private final KafkaProperties kafkaProperties;

    /** 一次调度循环最多处理几条 NEW 任务，避免一个 worker 占住调度线程过久。 */
    @Value("${realtime.replay.batch-size:5}")
    private int batchSize;

    /** 单条任务允许的最大尝试次数（含本次）。 */
    @Value("${realtime.replay.max-attempts:3}")
    private int maxAttempts;

    /** 整体启停开关，默认开启；故障演练时可临时关闭。 */
    @Value("${realtime.replay.enabled:true}")
    private boolean enabled;

    public ReplayWorker(ReplayTaskMapper replayTaskMapper,
                        DeadLetterRepository deadLetterRepository,
                        CdcDispatchService dispatchService,
                        KafkaProperties kafkaProperties) {
        this.replayTaskMapper = replayTaskMapper;
        this.deadLetterRepository = deadLetterRepository;
        this.dispatchService = dispatchService;
        this.kafkaProperties = kafkaProperties;
    }

    /**
     * 定时调度入口，默认 30 秒一次。任务执行本身可能耗时较长，使用 fixedDelay
     * 避免重叠执行；单实例部署足够，多实例并发抢占也安全（依赖 SQL 乐观锁）。
     */
    @Scheduled(fixedDelayString = "${realtime.replay.poll-interval-ms:30000}",
            initialDelayString = "${realtime.replay.poll-interval-ms:30000}")
    public void runOnce() {
        if (!enabled) {
            return;
        }
        List<ReplayTask> pending;
        try {
            pending = replayTaskMapper.findPendingForClaim(batchSize);
        } catch (Exception ex) {
            log.error("查询待重放任务失败", ex);
            return;
        }
        if (pending.isEmpty()) {
            return;
        }
        log.info("发现 {} 条待重放任务，开始处理", pending.size());
        for (ReplayTask task : pending) {
            try {
                tryProcess(task);
            } catch (Exception ex) {
                // 兜底：理论上 tryProcess 自己处理异常，这里只防御
                log.error("重放任务异常 id={}", task.getId(), ex);
            }
        }
    }

    /**
     * 抢占 + 执行单条任务。
     */
    private void tryProcess(ReplayTask task) {
        long taskId = task.getId();
        // 1) 抢占
        int claimed = replayTaskMapper.claim(taskId);
        if (claimed == 0) {
            log.debug("任务 id={} 已被其它 worker 抢占或状态变更，跳过", taskId);
            return;
        }

        // 重新读取，拿到最新 attempts
        ReplayTask current = findById(taskId);
        if (current == null) {
            log.warn("任务 id={} 抢占后无法读取，跳过", taskId);
            return;
        }

        if (current.getAttempts() != null && current.getAttempts() > maxAttempts) {
            String msg = "重试次数已达上限 " + maxAttempts;
            replayTaskMapper.markFailed(taskId, msg);
            log.warn("任务 id={} {}（不再自动重试，需 reset）", taskId, msg);
            return;
        }

        MDC.put("replayTask", String.valueOf(taskId));
        MDC.put("kafkaCoord", current.getTopic() + "-" + current.getPartitionId() +
                "-[" + current.getStartOffset() + "," + current.getEndOffset() + "]");
        try {
            log.info("开始重放：topic={} partition={} startOffset={} endOffset={} attempt={}",
                    current.getTopic(), current.getPartitionId(),
                    current.getStartOffset(), current.getEndOffset(), current.getAttempts());

            int processed = replayRange(current);

            int marked = deadLetterRepository.markProcessedByRange(
                    current.getTopic(), current.getPartitionId(),
                    current.getStartOffset(), current.getEndOffset());
            replayTaskMapper.markDone(taskId);
            log.info("重放完成：处理 {} 条记录，关联死信置为 PROCESSED {} 条", processed, marked);

        } catch (Exception ex) {
            String errMsg = ex.getClass().getSimpleName() + ": " +
                    (ex.getMessage() == null ? "" : ex.getMessage());
            if (errMsg.length() > 4000) {
                errMsg = errMsg.substring(0, 4000);
            }
            replayTaskMapper.markFailed(taskId, errMsg);
            log.error("重放失败 id={} 错误={}", taskId, errMsg, ex);
        } finally {
            MDC.remove("replayTask");
            MDC.remove("kafkaCoord");
        }
    }

    /**
     * 用独立 KafkaConsumer 拉取 [startOffset, endOffset]（含两端）范围内的消息，
     * 逐条交给 dispatchService 处理。
     */
    private int replayRange(ReplayTask task) {
        long startOffset = task.getStartOffset();
        long endOffset   = task.getEndOffset();
        TopicPartition tp = new TopicPartition(task.getTopic(), task.getPartitionId());

        Properties props = buildConsumerProps(task.getId());
        int processed = 0;

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<String, String>(props)) {
            consumer.assign(Collections.singletonList(tp));
            consumer.seek(tp, startOffset);

            int emptyPolls = 0;
            long nextExpected = startOffset;

            while (nextExpected <= endOffset) {
                ConsumerRecords<String, String> records = consumer.poll(POLL_TIMEOUT);
                if (records.isEmpty()) {
                    if (++emptyPolls >= EMPTY_POLL_LIMIT) {
                        throw new IllegalStateException(
                                "连续 " + EMPTY_POLL_LIMIT + " 次拉取为空，可能 offset 区间已被清理或上游无数据");
                    }
                    continue;
                }
                emptyPolls = 0;
                for (ConsumerRecord<String, String> record : records.records(tp)) {
                    if (record.offset() < startOffset) {
                        continue;
                    }
                    if (record.offset() > endOffset) {
                        return processed;
                    }
                    try {
                        dispatchService.dispatch(record);
                    } catch (Exception ex) {
                        throw new IllegalStateException(
                                "消息处理失败 offset=" + record.offset() + ": " + ex.getMessage(), ex);
                    }
                    processed++;
                    nextExpected = record.offset() + 1;
                }
            }
        }
        return processed;
    }

    private Properties buildConsumerProps(long taskId) {
        // 复用 spring.kafka.* 中的 bootstrap 与安全配置，避免重复声明
        Map<String, Object> consumerCfg =
                kafkaProperties.buildConsumerProperties();
        Properties props = new Properties();
        props.putAll(consumerCfg);
        // 关键覆盖：独立 group + 不参与 rebalance、不需要 auto-commit
        props.put("group.id", REPLAY_GROUP_PREFIX + taskId);
        props.put("enable.auto.commit", "false");
        props.put("auto.offset.reset", "none");
        props.put("key.deserializer", StringDeserializer.class.getName());
        props.put("value.deserializer", StringDeserializer.class.getName());
        return props;
    }

    private ReplayTask findById(long id) {
        return replayTaskMapper.findById(id);
    }
}
