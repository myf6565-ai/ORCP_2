package com.example.realtime.ingestion.service;

import com.example.realtime.common.model.CdcMessage;
import com.example.realtime.common.model.TopicConfig;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * CDC 分发的核心逻辑（与 Spring Kafka 解耦）。
 *
 * <p>Kafka 消费者（{@code CdcDispatcherConsumer}）和死信重放 worker
 * （{@code ReplayWorker}）都通过 {@link #dispatch(ConsumerRecord)} 完成
 * 「解析 → 启停校验 → 路由 → 落库」的统一流程。</p>
 *
 * <p>本类不做异常处理：把异常抛给调用方，让上层（Spring Kafka 错误处理器
 * 或 Replay worker）按各自策略处理。</p>
 */
@Service
public class CdcDispatchService {

    private static final Logger log = LoggerFactory.getLogger(CdcDispatchService.class);

    private static final TypeReference<CdcMessage<Map<String, Object>>> CDC_TYPE =
            new TypeReference<CdcMessage<Map<String, Object>>>() {
            };

    private final ObjectMapper objectMapper;
    private final Map<String, CdcApplyService> routes;
    private final TopicConfigRegistry topicConfigRegistry;

    public CdcDispatchService(ObjectMapper objectMapper,
                              List<AbstractOdsUpsertService> upsertServices,
                              TopicConfigRegistry topicConfigRegistry) {
        this.objectMapper = objectMapper;
        this.routes = buildRoutes(upsertServices);
        this.topicConfigRegistry = topicConfigRegistry;
        log.info("已注册 ODS 路由: {}", routes.keySet());
    }

    private static Map<String, CdcApplyService> buildRoutes(List<AbstractOdsUpsertService> services) {
        Map<String, CdcApplyService> map = new HashMap<String, CdcApplyService>();
        for (AbstractOdsUpsertService svc : services) {
            String table = svc.supportedTable();
            if (table == null || table.isEmpty()) {
                throw new IllegalStateException("UpsertService 必须声明 supportedTable: " + svc.getClass());
            }
            CdcApplyService prev = map.put(table, svc);
            if (prev != null) {
                throw new IllegalStateException("ODS 表 " + table + " 存在重复路由: "
                        + prev.getClass() + " vs " + svc.getClass());
            }
        }
        return map;
    }

    /**
     * 处理一条 Kafka 记录。
     *
     * @return {@code true} 表示已成功处理；{@code false} 表示按策略跳过
     *         （topic 未启用），调用方仍可视为「该消息已了结」。
     * @throws Exception 解析或落库异常，原样抛出
     */
    public boolean dispatch(ConsumerRecord<String, String> record) throws Exception {
        // 1. 启停校验：未启用的 topic 直接跳过
        if (!topicConfigRegistry.isTopicEnabled(record.topic())) {
            log.debug("跳过未启用的 topic={} offset={}", record.topic(), record.offset());
            return false;
        }

        // 2. 解析 CDC 消息
        CdcMessage<Map<String, Object>> msg = objectMapper.readValue(record.value(), CDC_TYPE);

        String table = msg.getTable();
        if (table == null || table.isEmpty()) {
            throw new IllegalArgumentException("CDC 消息缺少 table 字段");
        }

        // 3. 元数据 + 代码双重校验
        TopicConfig cfg = topicConfigRegistry.findByCdcTable(table);
        if (cfg == null) {
            throw new IllegalArgumentException("未在 realtime_topic_config 中注册的 table: " + table);
        }

        CdcApplyService service = routes.get(table);
        if (service == null) {
            throw new IllegalArgumentException("未知 table，无可用 ODS 处理器: " + table);
        }

        // 4. 执行落库
        service.apply(msg, record);
        return true;
    }
}
