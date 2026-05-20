package com.example.realtime.ingestion.controller;

import com.example.realtime.common.model.Result;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.HashMap;
import java.util.Map;

/**
 * 健康检查接口。
 *
 * <p>与 {@code /actuator/health} 功能一致，但保持统一的 {@link Result} 返回结构，
 * 便于前端 / 网关统一处理响应。</p>
 */
@RestController
@RequestMapping("/api/ingestion")
public class HealthController {

    /**
     * 返回服务存活状态。
     */
    @GetMapping("/health")
    public Result<Map<String, Object>> health() {
        Map<String, Object> data = new HashMap<String, Object>();
        data.put("status", "UP");
        data.put("service", "realtime-ingestion-service");
        return Result.ok(data);
    }
}
