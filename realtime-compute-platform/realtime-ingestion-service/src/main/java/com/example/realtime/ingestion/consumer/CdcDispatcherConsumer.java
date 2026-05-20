package com.example.realtime.ingestion.consumer;

import com.example.realtime.ingestion.service.CdcDispatchService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * 单一分发型 CDC 消费者。
 *
 * <p>本类只负责 Kafka 接入：监听 {@code ods.*} topic，把每条记录交给
 * {@link CdcDispatchService} 处理；处理结束后手动 ack。</p>
 *
 * <p>异常处理由容器级 {@code DefaultErrorHandler} 统一兜底（见
 * {@link com.example.realtime.ingestion.config.KafkaConsumerConfig}），
 * 本类内部不再做 try/catch，专注于成功路径与 MDC。</p>
 *
 * <p>核心分发逻辑被提取到 {@link CdcDispatchService}，与重放 worker 共用，
 * 避免维护两份。</p>
 */
@Component
public class CdcDispatcherConsumer {

    private static final Logger log = LoggerFactory.getLogger(CdcDispatcherConsumer.class);

    private final CdcDispatchService dispatchService;

    public CdcDispatcherConsumer(CdcDispatchService dispatchService) {
        this.dispatchService = dispatchService;
    }

    /**
     * 监听所有 {@code ods.*} topic 的消息。
     */
    @KafkaListener(topicPattern = "${realtime.consumer.topic-pattern:ods\\..*}")
    public void consume(ConsumerRecord<String, String> record, Acknowledgment ack) throws Exception {
        MDC.put("kafkaCoord", record.topic() + "-" + record.partition() + "-" + record.offset());
        try {
            dispatchService.dispatch(record);
            ack.acknowledge();
        } finally {
            MDC.remove("kafkaCoord");
        }
    }
}
