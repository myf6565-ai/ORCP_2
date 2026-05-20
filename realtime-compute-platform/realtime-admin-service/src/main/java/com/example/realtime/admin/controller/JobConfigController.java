package com.example.realtime.admin.controller;

import com.example.realtime.admin.service.JobConfigService;
import com.example.realtime.common.model.JobConfig;
import com.example.realtime.common.model.Result;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

/**
 * Flink job 配置查询接口。
 */
@RestController
@RequestMapping("/api/admin/jobs")
public class JobConfigController {

    private final JobConfigService jobConfigService;

    public JobConfigController(JobConfigService jobConfigService) {
        this.jobConfigService = jobConfigService;
    }

    /** 查询全部 Flink job 配置。 */
    @GetMapping
    public Result<List<JobConfig>> list() {
        return Result.ok(jobConfigService.listAll());
    }
}
