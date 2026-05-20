package com.example.realtime.admin.service;

import com.example.realtime.admin.mapper.JobConfigMapper;
import com.example.realtime.common.exception.BizException;
import com.example.realtime.common.model.JobConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.io.File;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Flink job 配置 + 统一作业管理服务。
 *
 * <p>把元数据（{@code realtime_job_config}）与 Flink REST 客户端
 * （{@link FlinkJobService}）粘合在一起，对外暴露三个动作：</p>
 * <ul>
 *   <li>{@link #startJob(String)}：上传 jar、提交作业、写回 runtime 信息。</li>
 *   <li>{@link #stopJob(String)}：触发 savepoint 并停止；清空 runtime 信息。</li>
 *   <li>{@link #cancelJob(String)}：直接取消，不出 savepoint。</li>
 * </ul>
 *
 * <p>{@link #listRuntimeView()} 把元数据与 Flink {@code /jobs/overview}
 * 关联返回，便于上层管理 UI 一次拿到「我注册了哪些作业 + 它们在 Flink 里
 * 当前是什么状态」。</p>
 */
@Service
public class JobConfigService {

    private static final Logger log = LoggerFactory.getLogger(JobConfigService.class);

    private final JobConfigMapper jobConfigMapper;
    private final FlinkJobService flinkJobService;

    public JobConfigService(JobConfigMapper jobConfigMapper, FlinkJobService flinkJobService) {
        this.jobConfigMapper = jobConfigMapper;
        this.flinkJobService = flinkJobService;
    }

    /** 查询全部 Flink job 配置。 */
    public List<JobConfig> listAll() {
        return jobConfigMapper.findAll();
    }

    /**
     * 启动一个作业：
     * <ol>
     *   <li>从 {@code realtime_job_config} 读取元数据。</li>
     *   <li>把 {@code jar_path} 指向的文件上传到 Flink，得到 {@code jarId}。</li>
     *   <li>用 {@code job_class} + {@code program_args} + {@code parallelism} 提交。</li>
     *   <li>把 {@code jarId} 与 {@code jobId} 写回元数据。</li>
     * </ol>
     */
    public Map<String, Object> startJob(String jobName) {
        JobConfig jobConfig = requireJobConfig(jobName);
        if (jobConfig.getEnabled() != null && jobConfig.getEnabled() == 0) {
            throw new BizException("JOB_DISABLED", "作业已禁用，请先 enable：" + jobName);
        }
        String jarPath = jobConfig.getJarPath();
        if (jarPath == null || jarPath.length() == 0) {
            throw new BizException("JOB_JAR_PATH_EMPTY", "作业未配置 jar_path：" + jobName);
        }
        File jarFile = new File(jarPath);
        log.info("准备启动作业 {}：上传 jar {}", jobName, jarFile.getAbsolutePath());

        String jarId = flinkJobService.uploadJar(jarFile);
        log.info("作业 {} jar 上传成功，jarId={}", jobName, jarId);

        String jobId = flinkJobService.runJar(
                jarId,
                jobConfig.getJobClass(),
                jobConfig.getProgramArgs(),
                jobConfig.getParallelism());
        log.info("作业 {} 提交成功，jobId={}", jobName, jobId);

        jobConfigMapper.updateRuntimeInfo(jobConfig.getId(), jarId, jobId);

        Map<String, Object> result = new LinkedHashMap<String, Object>();
        result.put("jobName", jobName);
        result.put("flinkJarId", jarId);
        result.put("flinkJobId", jobId);
        return result;
    }

    /**
     * 停止作业（触发 savepoint）。
     */
    public Map<String, Object> stopJob(String jobName) {
        JobConfig jobConfig = requireJobConfig(jobName);
        String jobId = jobConfig.getLastJobId();
        if (jobId == null || jobId.length() == 0) {
            throw new BizException("JOB_NOT_RUNNING", "作业未记录运行中 jobId：" + jobName);
        }
        String requestId = flinkJobService.stopJob(jobId, jobConfig.getSavepointDir());
        // 触发 savepoint 是异步的，但 admin 这边只需要清掉 jobId（实际作业可能还在做最后一次 checkpoint）
        jobConfigMapper.clearRuntimeInfo(jobConfig.getId());

        Map<String, Object> result = new LinkedHashMap<String, Object>();
        result.put("jobName", jobName);
        result.put("flinkJobId", jobId);
        result.put("savepointRequestId", requestId);
        result.put("savepointDir", jobConfig.getSavepointDir());
        return result;
    }

    /**
     * 取消作业（不触发 savepoint）。
     */
    public Map<String, Object> cancelJob(String jobName) {
        JobConfig jobConfig = requireJobConfig(jobName);
        String jobId = jobConfig.getLastJobId();
        if (jobId == null || jobId.length() == 0) {
            throw new BizException("JOB_NOT_RUNNING", "作业未记录运行中 jobId：" + jobName);
        }
        flinkJobService.cancelJob(jobId);
        jobConfigMapper.clearRuntimeInfo(jobConfig.getId());

        Map<String, Object> result = new LinkedHashMap<String, Object>();
        result.put("jobName", jobName);
        result.put("flinkJobId", jobId);
        return result;
    }

    /**
     * 拼接元数据 + Flink 实时状态的统一视图。
     *
     * <p>关联键采用「元数据 {@code last_job_id} == Flink overview 的 {@code jid}」，
     * 找不到匹配记录时 runtime 字段为 null。</p>
     */
    public List<Map<String, Object>> listRuntimeView() {
        List<JobConfig> configs = jobConfigMapper.findAll();
        List<Map<String, Object>> overview = flinkJobService.listJobsOverview();

        Map<String, Map<String, Object>> jidIndex = new HashMap<String, Map<String, Object>>();
        if (overview != null) {
            for (Map<String, Object> row : overview) {
                Object jid = row.get("jid");
                if (jid != null) {
                    jidIndex.put(jid.toString(), row);
                }
            }
        }

        List<Map<String, Object>> rows = new ArrayList<Map<String, Object>>(configs.size());
        for (JobConfig config : configs) {
            Map<String, Object> row = new LinkedHashMap<String, Object>();
            row.put("id", config.getId());
            row.put("jobName", config.getJobName());
            row.put("jobClass", config.getJobClass());
            row.put("jarPath", config.getJarPath());
            row.put("programArgs", config.getProgramArgs());
            row.put("parallelism", config.getParallelism());
            row.put("savepointDir", config.getSavepointDir());
            row.put("enabled", config.getEnabled());
            row.put("flinkJarId", config.getFlinkJarId());
            row.put("lastJobId", config.getLastJobId());

            Map<String, Object> runtime = config.getLastJobId() == null
                    ? null : jidIndex.get(config.getLastJobId());
            if (runtime != null) {
                row.put("runtimeState", runtime.get("state"));
                row.put("runtimeStartTime", runtime.get("start-time"));
                row.put("runtimeEndTime", runtime.get("end-time"));
                row.put("runtimeName", runtime.get("name"));
            } else {
                row.put("runtimeState", null);
                row.put("runtimeStartTime", null);
                row.put("runtimeEndTime", null);
                row.put("runtimeName", null);
            }
            rows.add(row);
        }
        return rows;
    }

    private JobConfig requireJobConfig(String jobName) {
        if (jobName == null || jobName.length() == 0) {
            throw new BizException("JOB_NAME_EMPTY", "jobName 不能为空");
        }
        JobConfig jobConfig = jobConfigMapper.findByName(jobName);
        if (jobConfig == null) {
            throw new BizException("JOB_NOT_FOUND", "作业未注册：" + jobName);
        }
        return jobConfig;
    }
}
