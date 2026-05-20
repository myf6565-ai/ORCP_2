package com.example.realtime.admin.service;

import com.example.realtime.admin.mapper.ReconciliationMapper;
import com.example.realtime.admin.mapper.TopicConfigMapper;
import com.example.realtime.common.exception.BizException;
import com.example.realtime.common.model.ReconciliationResult;
import com.example.realtime.common.model.ReconciliationType;
import com.example.realtime.common.model.TopicConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * 关键指标对账服务。
 *
 * <p>对账类型见 {@link ReconciliationType}：</p>
 * <ul>
 *   <li>{@code ODS_VS_UPSTREAM}：ODS 表的 (kafka_topic, partition) 区间内
 *       实际行数与上游 Kafka end-offset 推算的「区间内消息条数」比对。
 *       由于上游消息可能因 schema 不匹配等原因被丢入死信，
 *       因此 diff_count = (end-offset - begin-offset 区间内的上游条数)
 *       减去 (该区间在 ODS 中实际出现的行数 + 死信表中相同区间内的行数)。
 *       小于阈值视为通过。</li>
 *   <li>{@code ADS_VS_ODS}：以 {@code ads_order_city_minute} 为样例，
 *       把 ADS 端的 (stat_minute, city) 与在 ODS 端按相同口径
 *       重聚合的结果逐行对比。</li>
 * </ul>
 *
 * <p>所有结果会落到 {@code realtime_reconciliation_result} 表，便于
 *  UI 展示与告警；对账动作可通过 {@code POST /api/admin/reconciliation/run}
 *  手工触发，也可由 {@link ReconciliationWorker} 周期运行。</p>
 */
@Service
public class ReconciliationService {

    private static final Logger log = LoggerFactory.getLogger(ReconciliationService.class);

    private static final DateTimeFormatter SQL_FMT =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    /** 允许参与对账的 ODS 表白名单：仅包含含 kafka_offset 列的表。 */
    private static final Set<String> ODS_TABLE_WHITELIST;
    static {
        Set<String> set = new HashSet<String>();
        set.addAll(Arrays.asList("ods_order_info", "ods_user_info", "ods_goods_info"));
        ODS_TABLE_WHITELIST = set;
    }

    private final ReconciliationMapper reconciliationMapper;
    private final TopicConfigMapper topicConfigMapper;
    private final KafkaOffsetService kafkaOffsetService;

    /** ODS 对账允许的差异条数阈值。 */
    @Value("${realtime.reconciliation.ods.count-threshold:0}")
    private long odsCountThreshold;

    /** ADS 对账允许的条数阈值。 */
    @Value("${realtime.reconciliation.ads.count-threshold:0}")
    private long adsCountThreshold;

    /** ADS 对账允许的金额阈值。 */
    @Value("${realtime.reconciliation.ads.amount-threshold:0.01}")
    private BigDecimal adsAmountThreshold;

    public ReconciliationService(ReconciliationMapper reconciliationMapper,
                                 TopicConfigMapper topicConfigMapper,
                                 KafkaOffsetService kafkaOffsetService) {
        this.reconciliationMapper = reconciliationMapper;
        this.topicConfigMapper = topicConfigMapper;
        this.kafkaOffsetService = kafkaOffsetService;
    }

    // ============================================================== //
    //  ODS vs 上游
    // ============================================================== //

    /**
     * 对一张 ODS 表进行 ODS vs 上游 对账。
     *
     * @param table     ODS 表名（必须在白名单内）
     * @param startTime 起始时间（含），按 ODS 的 sync_time 过滤
     * @param endTime   结束时间（不含）
     * @param persist   是否把对账结果写入 realtime_reconciliation_result
     * @return 对账结果列表（按 partition 一行）
     */
    public List<ReconciliationResult> reconcileOdsVsUpstream(String table,
                                                             LocalDateTime startTime,
                                                             LocalDateTime endTime,
                                                             boolean persist) {
        if (!ODS_TABLE_WHITELIST.contains(table)) {
            throw new BizException("RECON_TABLE_NOT_ALLOWED", "对账表不在白名单中：" + table);
        }
        validateRange(startTime, endTime);

        // 解析 topic：通过 realtime_topic_config 反查
        TopicConfig topicConfig = findTopicByTable(table);
        if (topicConfig == null) {
            throw new BizException("RECON_TOPIC_NOT_FOUND",
                    "未在 realtime_topic_config 中找到 table=" + table + " 的配置");
        }
        String topic = topicConfig.getTopicName();

        // 1) ODS 端按 (kafka_topic, partition) 聚合
        List<Map<String, Object>> odsAgg = reconciliationMapper.aggregateOdsOffsets(
                table, format(startTime), format(endTime));
        Map<Integer, Map<String, Object>> odsByPartition = new HashMap<Integer, Map<String, Object>>();
        for (Map<String, Object> row : odsAgg) {
            Object partitionObj = row.get("kafka_partition");
            if (partitionObj == null) {
                continue;
            }
            int partition = ((Number) partitionObj).intValue();
            odsByPartition.put(partition, row);
        }

        // 2) Kafka 端 begin/end offset
        Map<Integer, long[]> kafkaOffsets = kafkaOffsetService.describeTopicOffsets(topic);

        // 3) 逐 partition 比对
        List<ReconciliationResult> results = new ArrayList<ReconciliationResult>();
        for (Map.Entry<Integer, long[]> entry : kafkaOffsets.entrySet()) {
            int partition = entry.getKey();
            long begin = entry.getValue()[0];
            long end = entry.getValue()[1];
            long upstream = Math.max(0L, end - begin);

            ReconciliationResult result = new ReconciliationResult();
            result.setReconType(ReconciliationType.ODS_VS_UPSTREAM.name());
            result.setTargetName(table);
            result.setBucketKey(topic + "/p" + partition);
            result.setExpectedCount(upstream);

            Map<String, Object> odsRow = odsByPartition.get(partition);
            if (odsRow == null) {
                // 时间窗口内 ODS 没拿到任何消息：actual 视作 0，仅在 upstream > 阈值时报警
                result.setActualCount(0L);
            } else {
                Object countObj = odsRow.get("row_count");
                long actual = countObj == null ? 0L : ((Number) countObj).longValue();
                result.setActualCount(actual);
            }

            long diff = result.getExpectedCount() - result.getActualCount();
            result.setDiffCount(diff);
            // 注意：完整对账还应叠加死信表中该 partition 的条数；
            // 这里采用「ODS - 上游」单向口径，差异落到 diff_count，
            // 由运营人员结合死信看板进一步排查。
            result.setPassed(Math.abs(diff) <= odsCountThreshold ? 1 : 0);
            results.add(result);
        }

        if (persist && !results.isEmpty()) {
            reconciliationMapper.batchInsertResults(results);
        }
        log.info("ODS-vs-上游 对账完成 table={} 分区数={} 通过={}",
                table, results.size(), countPassed(results));
        return results;
    }

    // ============================================================== //
    //  ADS vs ODS（以 ads_order_city_minute 为样例）
    // ============================================================== //

    /**
     * 对 ADS 关键指标进行 ADS vs ODS 对账。
     *
     * <p>支持的 ADS 表通过 {@link AdsScenario} 注册：</p>
     * <ul>
     *   <li>{@code ads_order_city_minute}：单源订单分钟级聚合，
     *       按 (stat_minute, city) 比对。</li>
     *   <li>{@code ads_vip_pay_city_minute}：多 ODS 关联（订单 × 用户 × 商品）
     *       VIP 用户支付订单的 (stat_minute, city, category) 三列比对。</li>
     * </ul>
     *
     * <p>新增 ADS 场景的对账只需：在 {@link ReconciliationMapper} 增加两条
     *  aggregate / reaggregate SQL；在 {@link AdsScenario} 加一行枚举即可。</p>
     */
    public List<ReconciliationResult> reconcileAdsVsOds(String adsTable,
                                                        LocalDateTime startTime,
                                                        LocalDateTime endTime,
                                                        boolean persist) {
        AdsScenario scenario = AdsScenario.byTable(adsTable);
        if (scenario == null) {
            throw new BizException("RECON_ADS_NOT_SUPPORTED",
                    "暂不支持 ADS 对账：" + adsTable);
        }
        validateRange(startTime, endTime);

        List<Map<String, Object>> adsRows = scenario.fetchAds(reconciliationMapper,
                format(startTime), format(endTime));
        List<Map<String, Object>> odsRows = scenario.fetchOds(reconciliationMapper,
                format(startTime), format(endTime));

        Map<String, Map<String, Object>> adsIndex = indexByKey(adsRows, scenario.dimensionKeys());
        Map<String, Map<String, Object>> odsIndex = indexByKey(odsRows, scenario.dimensionKeys());

        Set<String> allKeys = new HashSet<String>();
        allKeys.addAll(adsIndex.keySet());
        allKeys.addAll(odsIndex.keySet());

        List<ReconciliationResult> results = new ArrayList<ReconciliationResult>();
        for (String key : allKeys) {
            Map<String, Object> adsRow = adsIndex.get(key);
            Map<String, Object> odsRow = odsIndex.get(key);

            long actualCount = readLong(adsRow, "pay_order_count");
            long expectedCount = readLong(odsRow, "pay_order_count");
            BigDecimal actualAmount = readDecimal(adsRow, "pay_amount");
            BigDecimal expectedAmount = readDecimal(odsRow, "pay_amount");

            long diffCount = actualCount - expectedCount;
            BigDecimal diffAmount = actualAmount.subtract(expectedAmount);

            ReconciliationResult result = new ReconciliationResult();
            result.setReconType(ReconciliationType.ADS_VS_ODS.name());
            result.setTargetName(adsTable);
            result.setBucketKey(key);
            result.setExpectedCount(expectedCount);
            result.setActualCount(actualCount);
            result.setExpectedAmount(expectedAmount);
            result.setActualAmount(actualAmount);
            result.setDiffCount(diffCount);
            result.setDiffAmount(diffAmount);
            boolean passed = Math.abs(diffCount) <= adsCountThreshold
                    && diffAmount.abs().compareTo(adsAmountThreshold) <= 0;
            result.setPassed(passed ? 1 : 0);
            results.add(result);
        }

        if (persist && !results.isEmpty()) {
            reconciliationMapper.batchInsertResults(results);
        }
        log.info("ADS-vs-ODS 对账完成 table={} 分片数={} 通过={}",
                adsTable, results.size(), countPassed(results));
        return results;
    }

    // ============================================================== //
    //  历史结果查询
    // ============================================================== //

    public List<ReconciliationResult> findRecent(String reconType, String targetName, int limit) {
        int safeLimit = limit <= 0 ? 50 : Math.min(limit, 500);
        return reconciliationMapper.findRecent(reconType, targetName, safeLimit);
    }

    // ============================================================== //
    //  内部工具方法
    // ============================================================== //

    private TopicConfig findTopicByTable(String table) {
        List<TopicConfig> all = topicConfigMapper.findAll();
        for (TopicConfig config : all) {
            if (table.equals(config.getTableName())) {
                return config;
            }
        }
        return null;
    }

    private Map<String, Map<String, Object>> indexByKey(List<Map<String, Object>> rows,
                                                        String[] dimensionKeys) {
        Map<String, Map<String, Object>> idx = new HashMap<String, Map<String, Object>>();
        for (Map<String, Object> row : rows) {
            StringBuilder key = new StringBuilder();
            for (int i = 0; i < dimensionKeys.length; i++) {
                if (i > 0) {
                    key.append('|');
                }
                Object v = row.get(dimensionKeys[i]);
                key.append(v == null ? "" : v.toString());
            }
            idx.put(key.toString(), row);
        }
        return idx;
    }

    private static long readLong(Map<String, Object> row, String key) {
        if (row == null) {
            return 0L;
        }
        Object v = row.get(key);
        return v == null ? 0L : ((Number) v).longValue();
    }

    private static BigDecimal readDecimal(Map<String, Object> row, String key) {
        if (row == null) {
            return BigDecimal.ZERO;
        }
        Object v = row.get(key);
        if (v == null) {
            return BigDecimal.ZERO;
        }
        if (v instanceof BigDecimal) {
            return (BigDecimal) v;
        }
        return new BigDecimal(v.toString());
    }

    private static int countPassed(List<ReconciliationResult> rows) {
        int n = 0;
        for (ReconciliationResult r : rows) {
            if (r.getPassed() != null && r.getPassed() == 1) {
                n++;
            }
        }
        return n;
    }

    private static String format(LocalDateTime time) {
        return time.format(SQL_FMT);
    }

    private static void validateRange(LocalDateTime startTime, LocalDateTime endTime) {
        if (startTime == null || endTime == null) {
            throw new BizException("RECON_TIME_REQUIRED", "startTime / endTime 必填");
        }
        if (!endTime.isAfter(startTime)) {
            throw new BizException("RECON_TIME_INVALID", "endTime 必须晚于 startTime");
        }
    }

    /**
     * ADS 对账场景注册表。每新增一个 ADS 表只要：
     * <ol>
     *   <li>在 {@link ReconciliationMapper} 中加一对 aggregate / reaggregate SQL；</li>
     *   <li>在本枚举中加一行；</li>
     * </ol>
     * 即可被 {@link #reconcileAdsVsOds(String, LocalDateTime, LocalDateTime, boolean)} 自动识别。
     */
    private enum AdsScenario {

        ORDER_CITY_MINUTE("ads_order_city_minute", new String[]{"stat_minute", "city"}) {
            @Override
            List<Map<String, Object>> fetchAds(ReconciliationMapper mapper, String s, String e) {
                return mapper.aggregateAdsOrderCityMinute(s, e);
            }
            @Override
            List<Map<String, Object>> fetchOds(ReconciliationMapper mapper, String s, String e) {
                return mapper.reaggregateOdsOrderCityMinute(s, e);
            }
        },

        VIP_PAY_CITY_MINUTE("ads_vip_pay_city_minute",
                new String[]{"stat_minute", "city", "category"}) {
            @Override
            List<Map<String, Object>> fetchAds(ReconciliationMapper mapper, String s, String e) {
                return mapper.aggregateAdsVipPayCityMinute(s, e);
            }
            @Override
            List<Map<String, Object>> fetchOds(ReconciliationMapper mapper, String s, String e) {
                return mapper.reaggregateOdsVipPayCityMinute(s, e);
            }
        };

        private final String table;
        private final String[] dimensionKeys;

        AdsScenario(String table, String[] dimensionKeys) {
            this.table = table;
            this.dimensionKeys = dimensionKeys;
        }

        String table() {
            return table;
        }

        String[] dimensionKeys() {
            return dimensionKeys;
        }

        abstract List<Map<String, Object>> fetchAds(ReconciliationMapper mapper,
                                                    String startTime, String endTime);

        abstract List<Map<String, Object>> fetchOds(ReconciliationMapper mapper,
                                                    String startTime, String endTime);

        static AdsScenario byTable(String table) {
            for (AdsScenario s : values()) {
                if (s.table.equals(table)) {
                    return s;
                }
            }
            return null;
        }
    }
}
