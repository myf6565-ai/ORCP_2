package com.example.realtime.admin.service;

import com.example.realtime.common.exception.BizException;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import javax.annotation.PostConstruct;
import javax.annotation.PreDestroy;
import java.time.Duration;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

/**
 * Kafka 上游 offset 查询服务。
 *
 * <p>对账 worker 通过本服务查询某个 topic 各 partition 当前的
 * begin / end offset，从而推算「上游消息总条数 = end - begin」。
 * 与正常消费链路相互独立，仅使用 {@link AdminClient}。</p>
 *
 * <p>当 Kafka 不可达或 topic 不存在时，方法抛出 {@link BizException}，
 * 由全局异常处理器统一返回标准错误码。</p>
 */
@Service
public class KafkaOffsetService {

    private static final Logger log = LoggerFactory.getLogger(KafkaOffsetService.class);

    /** Kafka 操作超时（默认 8 秒，足够覆盖跨机房延迟）。 */
    private static final Duration KAFKA_OP_TIMEOUT = Duration.ofSeconds(8);

    /** Kafka bootstrap 列表，复用 ingestion-service 同名键。 */
    @Value("${spring.kafka.bootstrap-servers:127.0.0.1:9092}")
    private String bootstrapServers;

    private volatile AdminClient adminClient;

    @PostConstruct
    public void init() {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(AdminClientConfig.CLIENT_ID_CONFIG, "realtime-admin-recon");
        props.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG,
                (int) KAFKA_OP_TIMEOUT.toMillis());
        props.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG,
                (int) KAFKA_OP_TIMEOUT.toMillis());
        // 懒加载：第一次真正调用时才完成 TCP 连接，避免 admin-service 在
        // Kafka 不可用时直接启动失败
        try {
            this.adminClient = AdminClient.create(props);
        } catch (Exception ex) {
            log.warn("AdminClient 初始化失败，对账接口将返回错误：{}", ex.toString());
        }
    }

    @PreDestroy
    public void close() {
        if (adminClient != null) {
            adminClient.close(Duration.ofSeconds(2));
        }
    }

    /**
     * 查询指定 topic 各 partition 的 (beginOffset, endOffset)。
     *
     * @param topic 不能为空
     * @return key 为 partitionId，value 为长度 2 的 long[]：[beginOffset, endOffset]
     */
    public Map<Integer, long[]> describeTopicOffsets(String topic) {
        if (topic == null || topic.length() == 0) {
            throw new BizException("KAFKA_TOPIC_EMPTY", "topic 不能为空");
        }
        if (adminClient == null) {
            throw new BizException("KAFKA_ADMIN_UNAVAILABLE", "Kafka AdminClient 未就绪");
        }
        try {
            // 1) 取 partition 列表
            TopicDescription desc = adminClient
                    .describeTopics(Collections.singleton(topic))
                    .all()
                    .get(KAFKA_OP_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)
                    .get(topic);
            if (desc == null) {
                throw new BizException("KAFKA_TOPIC_NOT_FOUND", "topic 不存在：" + topic);
            }

            // 2) 同时拉 begin / end offset
            Map<TopicPartition, OffsetSpec> beginRequest = new HashMap<TopicPartition, OffsetSpec>();
            Map<TopicPartition, OffsetSpec> endRequest = new HashMap<TopicPartition, OffsetSpec>();
            for (TopicPartitionInfo info : desc.partitions()) {
                TopicPartition tp = new TopicPartition(topic, info.partition());
                beginRequest.put(tp, OffsetSpec.earliest());
                endRequest.put(tp, OffsetSpec.latest());
            }
            Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> beginResult =
                    adminClient.listOffsets(beginRequest).all()
                            .get(KAFKA_OP_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> endResult =
                    adminClient.listOffsets(endRequest).all()
                            .get(KAFKA_OP_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            Map<Integer, long[]> offsets = new HashMap<Integer, long[]>();
            for (Map.Entry<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> e
                    : beginResult.entrySet()) {
                long beginOffset = e.getValue().offset();
                ListOffsetsResult.ListOffsetsResultInfo endInfo = endResult.get(e.getKey());
                long endOffset = endInfo == null ? beginOffset : endInfo.offset();
                offsets.put(e.getKey().partition(), new long[]{beginOffset, endOffset});
            }
            return offsets;
        } catch (BizException ex) {
            throw ex;
        } catch (Exception ex) {
            log.error("查询 Kafka offset 失败 topic={}：{}", topic, ex.toString(), ex);
            throw new BizException("KAFKA_OFFSET_FAILED",
                    "查询 Kafka offset 失败：" + ex.getMessage());
        }
    }

    /** 返回上游 topic 总消息数（end - begin 求和）。 */
    public long totalMessageCount(String topic) {
        Map<Integer, long[]> offsets = describeTopicOffsets(topic);
        long total = 0L;
        Collection<long[]> values = offsets.values();
        for (long[] pair : values) {
            total += Math.max(0L, pair[1] - pair[0]);
        }
        return total;
    }
}
