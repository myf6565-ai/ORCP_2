package com.example.realtime.admin.controller;

import com.example.realtime.admin.service.FlinkJobService;
import com.example.realtime.admin.service.JobConfigService;
import com.example.realtime.common.model.Result;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;

/**
 * Flink 作业状态查询 + 统一作业管理接口。
 *
 * <ul>
 *   <li>{@code GET    /api/admin/flink/jobs}：直接透传 Flink REST 当前作业列表（兼容旧接口）。</li>
 *   <li>{@code GET    /api/admin/flink/jobs/runtime}：元数据 + Flink overview 的合并视图。</li>
 *   <li>{@code POST   /api/admin/flink/jobs/{name}/start}：上传 jar 并提交作业。</li>
 *   <li>{@code POST   /api/admin/flink/jobs/{name}/stop}：触发 savepoint 后停止作业。</li>
 *   <li>{@code POST   /api/admin/flink/jobs/{name}/cancel}：直接 cancel 作业。</li>
 * </ul>
 */
@RestController
@RequestMapping("/api/admin/flink")
public class FlinkJobController {

    private final FlinkJobService flinkJobService;
    private final JobConfigService jobConfigService;

    public FlinkJobController(FlinkJobService flinkJobService,
                              JobConfigService jobConfigService) {
        this.flinkJobService = flinkJobService;
        this.jobConfigService = jobConfigService;
    }

    /** 查询当前 Flink 集群上的 job 列表（透传 Flink REST）。 */
    @GetMapping("/jobs")
    public Result<Map<String, Object>> jobs() {
        return Result.ok(flinkJobService.listJobs());
    }

    /** 查询元数据 + Flink runtime 的合并视图。 */
    @GetMapping("/jobs/runtime")
    public Result<List<Map<String, Object>>> runtime() {
        return Result.ok(jobConfigService.listRuntimeView());
    }

    /** 启动一个作业（上传 jar + 提交）。 */
    @PostMapping("/jobs/{name}/start")
    public Result<Map<String, Object>> start(@PathVariable("name") String name) {
        return Result.ok(jobConfigService.startJob(name));
    }

    /** 停止一个作业（触发 savepoint 后退出）。 */
    @PostMapping("/jobs/{name}/stop")
    public Result<Map<String, Object>> stop(@PathVariable("name") String name) {
        return Result.ok(jobConfigService.stopJob(name));
    }

    /** 取消一个作业（不出 savepoint，立即 CANCELED）。 */
    @PostMapping("/jobs/{name}/cancel")
    public Result<Map<String, Object>> cancel(@PathVariable("name") String name) {
        return Result.ok(jobConfigService.cancelJob(name));
    }
}
