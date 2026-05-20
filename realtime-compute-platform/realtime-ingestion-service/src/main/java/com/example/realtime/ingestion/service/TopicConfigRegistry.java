package com.example.realtime.ingestion.service;

import com.example.realtime.common.model.TopicConfig;
import com.example.realtime.ingestion.mapper.TopicConfigMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import javax.annotation.PostConstruct;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

/**
 * topic 配置内存注册表。
 *
 * <p>启动时从 {@code realtime_topic_config} 加载启用项，并按固定间隔刷新；
 * 分发 Consumer 据此判断"消息是否应被处理"。</p>
 *
 * <p>为避免引入数据库轮询带来的耦合，刷新频率默认 60 秒一次，运维通过
 * {@code UPDATE realtime_topic_config SET enabled = 0 WHERE topic_name = ?}
 * 即可在下一次刷新窗口内停掉某张表的同步。</p>
 */
@Component
public class TopicConfigRegistry {

    private static final Logger log = LoggerFactory.getLogger(TopicConfigRegistry.class);

    private final TopicConfigMapper mapper;

    /** 缓存：topic_name -> TopicConfig（仅含启用项）。 */
    private final AtomicReference<Map<String, TopicConfig>> byTopic =
            new AtomicReference<Map<String, TopicConfig>>(new HashMap<String, TopicConfig>());

    /** 缓存：业务表名（CDC table 字段，如 order_info）-> TopicConfig。 */
    private final AtomicReference<Map<String, TopicConfig>> byTable =
            new AtomicReference<Map<String, TopicConfig>>(new HashMap<String, TopicConfig>());

    public TopicConfigRegistry(TopicConfigMapper mapper) {
        this.mapper = mapper;
    }

    @PostConstruct
    public void init() {
        refresh();
    }

    /**
     * 定时刷新缓存，默认每 60 秒一次。失败仅打日志，保留旧缓存继续工作。
     */
    @Scheduled(fixedDelayString = "${realtime.topic-config.refresh-interval-ms:60000}",
            initialDelayString = "${realtime.topic-config.refresh-interval-ms:60000}")
    public void refresh() {
        try {
            List<TopicConfig> rows = mapper.findEnabled();
            Map<String, TopicConfig> topicMap = new HashMap<String, TopicConfig>();
            Map<String, TopicConfig> tableMap = new HashMap<String, TopicConfig>();
            for (TopicConfig cfg : rows) {
                topicMap.put(cfg.getTopicName(), cfg);
                String tableKey = stripOdsPrefix(cfg.getTableName());
                tableMap.put(tableKey, cfg);
            }
            byTopic.set(topicMap);
            byTable.set(tableMap);
            log.info("topic 配置已刷新，启用项 {} 条: {}", rows.size(), topicMap.keySet());
        } catch (Exception ex) {
            log.error("刷新 topic 配置失败，沿用旧缓存", ex);
        }
    }

    /** 判断给定 Kafka topic 是否启用。 */
    public boolean isTopicEnabled(String topicName) {
        return byTopic.get().containsKey(topicName);
    }

    /**
     * 根据 CDC 消息中的 {@code table} 字段（如 {@code order_info}）查找配置。
     *
     * <p>表配置中的 {@code table_name} 形如 {@code ods_order_info}，会自动去掉
     * {@code ods_} 前缀以与 CDC 字段对齐。</p>
     */
    public TopicConfig findByCdcTable(String cdcTable) {
        return byTable.get().get(cdcTable);
    }

    /** 当前已注册的 topic 名集合。 */
    public Set<String> enabledTopics() {
        return new HashSet<String>(byTopic.get().keySet());
    }

    /** 当前已注册的 CDC 表集合。 */
    public Set<String> enabledTables() {
        return new HashSet<String>(byTable.get().keySet());
    }

    private static String stripOdsPrefix(String tableName) {
        if (tableName == null) {
            return "";
        }
        return tableName.startsWith("ods_") ? tableName.substring(4) : tableName;
    }
}
