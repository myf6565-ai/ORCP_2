package com.example.realtime.admin.controller;

import com.example.realtime.common.model.Result;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.HashMap;
import java.util.Map;

/**
 * admin-service 健康检查接口。
 */
@RestController
@RequestMapping("/api/admin")
public class HealthController {

    @GetMapping("/health")
    public Result<Map<String, Object>> health() {
        Map<String, Object> data = new HashMap<String, Object>();
        data.put("status", "UP");
        data.put("service", "realtime-admin-service");
        return Result.ok(data);
    }
}
