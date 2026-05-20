package com.example.realtime.admin.controller;

import com.example.realtime.admin.service.ReconciliationService;
import com.example.realtime.common.model.ReconciliationResult;
import com.example.realtime.common.model.Result;
import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.LocalDateTime;
import java.util.List;

/**
 * 关键指标对账接口。
 *
 * <ul>
 *   <li>{@code GET  /api/admin/reconciliation/ods}：触发一次 ODS vs 上游对账。</li>
 *   <li>{@code GET  /api/admin/reconciliation/ads}：触发一次 ADS vs ODS 对账。</li>
 *   <li>{@code GET  /api/admin/reconciliation/results}：查询历史对账结果。</li>
 *   <li>{@code POST /api/admin/reconciliation/run}：批量跑当前所有支持的对账，结果落库。</li>
 * </ul>
 *
 * <p>时间参数使用 ISO 格式（{@code 2026-05-17T10:00:00}），由 Spring 自动解析为
 * {@link LocalDateTime}。</p>
 */
@RestController
@RequestMapping("/api/admin/reconciliation")
public class ReconciliationController {

    private final ReconciliationService reconciliationService;

    public ReconciliationController(ReconciliationService reconciliationService) {
        this.reconciliationService = reconciliationService;
    }

    /**
     * 触发一次 ODS vs 上游 对账，默认结果不入库（便于人工探查）。
     */
    @GetMapping("/ods")
    public Result<List<ReconciliationResult>> reconcileOds(
            @RequestParam("table") String table,
            @RequestParam("startTime")
            @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) LocalDateTime startTime,
            @RequestParam("endTime")
            @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) LocalDateTime endTime,
            @RequestParam(value = "persist", defaultValue = "false") boolean persist) {
        return Result.ok(reconciliationService.reconcileOdsVsUpstream(
                table, startTime, endTime, persist));
    }

    /**
     * 触发一次 ADS vs ODS 对账。
     */
    @GetMapping("/ads")
    public Result<List<ReconciliationResult>> reconcileAds(
            @RequestParam("table") String table,
            @RequestParam("startTime")
            @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) LocalDateTime startTime,
            @RequestParam("endTime")
            @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) LocalDateTime endTime,
            @RequestParam(value = "persist", defaultValue = "false") boolean persist) {
        return Result.ok(reconciliationService.reconcileAdsVsOds(
                table, startTime, endTime, persist));
    }

    /**
     * 查询最近的对账结果，按 id 倒序。
     */
    @GetMapping("/results")
    public Result<List<ReconciliationResult>> results(
            @RequestParam(value = "reconType", required = false) String reconType,
            @RequestParam(value = "targetName", required = false) String targetName,
            @RequestParam(value = "limit", defaultValue = "50") int limit) {
        return Result.ok(reconciliationService.findRecent(reconType, targetName, limit));
    }
}
