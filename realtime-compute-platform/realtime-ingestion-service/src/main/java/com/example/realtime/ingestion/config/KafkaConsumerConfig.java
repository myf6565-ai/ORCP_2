package com.example.realtime.ingestion.config;

import com.example.realtime.ingestion.service.DeadLetterService;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.ConsumerRecordRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

/**
 * 集中存放 Kafka 与 JSON 相关的 Bean 定义。
 *
 * <p>核心改造：将原本分散在每个 Consumer 内的 try/catch 改为容器级的
 * {@link DefaultErrorHandler} + 自定义 Recoverer：</p>
 * <ul>
 *   <li>消费方法保持"成功路径"，异常自然抛出；</li>
 *   <li>容器按配置的退避策略重试；</li>
 *   <li>重试用尽后由 Recoverer 写入死信表，并由 {@link DefaultErrorHandler}
 *       决定是否提交 offset（默认提交，避免脏数据阻塞分区）。</li>
 * </ul>
 */
@Configuration
public class KafkaConsumerConfig {

    private static final Logger log = LoggerFactory.getLogger(KafkaConsumerConfig.class);

    /** 单条消息的重试次数。默认 0 = 不重试，直接进入死信。 */
    @Value("${realtime.consumer.retry.attempts:0}")
    private long retryAttempts;

    /** 每次重试之间的间隔毫秒。 */
    @Value("${realtime.consumer.retry.interval-ms:1000}")
    private long retryIntervalMs;

    /**
     * 自定义 ObjectMapper：注册 JSR310 模块，关闭日期写为时间戳，忽略未知字段。
     */
    @Bean
    @Primary
    public ObjectMapper objectMapper() {
        return new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
                .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);
    }

    /**
     * 死信 Recoverer：将处理失败的消息写入 {@code realtime_dead_letter} 表。
     */
    @Bean
    public ConsumerRecordRecoverer deadLetterRecoverer(DeadLetterService deadLetterService) {
        return (record, ex) -> {
            // record 在 Spring Kafka 内部保证为 ConsumerRecord<?, ?>
            @SuppressWarnings({"unchecked", "rawtypes"})
            org.apache.kafka.clients.consumer.ConsumerRecord<String, String> casted =
                    (org.apache.kafka.clients.consumer.ConsumerRecord) record;
            Throwable cause = ex.getCause() != null ? ex.getCause() : ex;
            Exception wrapped = (cause instanceof Exception)
                    ? (Exception) cause
                    : new RuntimeException(cause);
            log.error("消息进入死信 topic={} partition={} offset={}",
                    casted.topic(), casted.partition(), casted.offset(), cause);
            deadLetterService.save(casted, wrapped);
        };
    }

    /**
     * 容器级错误处理器。
     *
     * <p>{@link DefaultErrorHandler} 默认会在恢复（即 Recoverer 执行成功）后
     * 提交当前 offset，从而保证脏数据不会阻塞整个分区。</p>
     */
    @Bean
    public CommonErrorHandler kafkaErrorHandler(ConsumerRecordRecoverer deadLetterRecoverer) {
        FixedBackOff backOff = new FixedBackOff(retryIntervalMs, retryAttempts);
        DefaultErrorHandler handler = new DefaultErrorHandler(deadLetterRecoverer, backOff);
        // 反序列化错误等"不可恢复"异常没有重试意义，直接交给 Recoverer
        handler.addNotRetryableExceptions(IllegalArgumentException.class);
        return handler;
    }
}
