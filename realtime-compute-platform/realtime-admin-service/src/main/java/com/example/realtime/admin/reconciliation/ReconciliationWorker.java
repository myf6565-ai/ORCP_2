package com.example.realtime.admin.reconciliation;

import com.example.realtime.admin.service.ReconciliationService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.time.temporal.ChronoUnit;

/**
 * 定时对账 worker。
 *
 * <p>默认每 5 分钟跑一次，对最近一段时间窗口内的 ODS 表与 ADS 关键指标做
 * 对账，结果入库 {@code realtime_reconciliation_result}。</p>
 *
 * <p>开关：{@code realtime.reconciliation.worker.enabled=true}（默认开启）。
 * 如希望仅在某些环境（如生产）启用，可在对应 profile 中关闭。</p>
 */
@Component
@ConditionalOnProperty(prefix = "realtime.reconciliation.worker", name = "enabled",
        havingValue = "true", matchIfMissing = true)
public class ReconciliationWorker {

    private static final Logger log = LoggerFactory.getLogger(ReconciliationWorker.class);

    private final ReconciliationService reconciliationService;

    /** 时间窗口长度（分钟），默认 5。worker 每次对账「[当前-延迟-窗口, 当前-延迟)」。 */
    @Value("${realtime.reconciliation.worker.window-minutes:5}")
    private int windowMinutes;

    /** 延迟分钟数，默认 2，避免恰好取到正在写入的当前分钟。 */
    @Value("${realtime.reconciliation.worker.delay-minutes:2}")
    private int delayMinutes;

    /** ODS 对账目标表清单（逗号分隔），可在 application.yml 覆盖。 */
    @Value("${realtime.reconciliation.worker.ods-tables:ods_order_info,ods_user_info}")
    private String odsTables;

    /** ADS 对账目标表清单（逗号分隔），默认覆盖单源订单与多 ODS 关联的 VIP 场景。 */
    @Value("${realtime.reconciliation.worker.ads-tables:ads_order_city_minute,ads_vip_pay_city_minute}")
    private String adsTables;

    public ReconciliationWorker(ReconciliationService reconciliationService) {
        this.reconciliationService = reconciliationService;
    }

    /**
     * 调度入口。{@code fixedDelay} 默认 5 分钟，避免重叠执行。
     */
    @Scheduled(fixedDelayString = "${realtime.reconciliation.worker.fixed-delay-ms:300000}",
            initialDelayString = "${realtime.reconciliation.worker.initial-delay-ms:60000}")
    public void runOnce() {
        LocalDateTime now = LocalDateTime.now();
        LocalDateTime endTime = now.minus(delayMinutes, ChronoUnit.MINUTES);
        LocalDateTime startTime = endTime.minus(windowMinutes, ChronoUnit.MINUTES);

        MDC.put("reconWindow", startTime + "~" + endTime);
        try {
            for (String table : split(odsTables)) {
                runOdsSafely(table, startTime, endTime);
            }
            for (String table : split(adsTables)) {
                runAdsSafely(table, startTime, endTime);
            }
        } finally {
            MDC.remove("reconWindow");
        }
    }

    private void runOdsSafely(String table, LocalDateTime startTime, LocalDateTime endTime) {
        try {
            reconciliationService.reconcileOdsVsUpstream(table, startTime, endTime, true);
        } catch (Exception ex) {
            log.warn("ODS 对账失败 table={}：{}", table, ex.toString());
        }
    }

    private void runAdsSafely(String table, LocalDateTime startTime, LocalDateTime endTime) {
        try {
            reconciliationService.reconcileAdsVsOds(table, startTime, endTime, true);
        } catch (Exception ex) {
            log.warn("ADS 对账失败 table={}：{}", table, ex.toString());
        }
    }

    private static String[] split(String csv) {
        if (csv == null || csv.length() == 0) {
            return new String[0];
        }
        String[] tokens = csv.split(",");
        java.util.List<String> filtered = new java.util.ArrayList<String>(tokens.length);
        for (String token : tokens) {
            String trimmed = token.trim();
            if (trimmed.length() > 0) {
                filtered.add(trimmed);
            }
        }
        return filtered.toArray(new String[0]);
    }
}
