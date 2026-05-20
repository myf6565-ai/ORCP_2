package com.example.realtime.common.model;

import java.time.LocalDateTime;

/**
 * {@code realtime_job_config} 表的实体。
 *
 * <p>一行 = 一个 admin-service 可独立提交 / 启停的 Flink 作业。
 * 启动时由 admin-service 上传 jar 到 Flink，并把上传得到的
 * {@code flinkJarId} 与提交后的 {@code lastJobId} 写回本表，
 * 便于后续 stop / cancel / 状态展示。</p>
 */
public class JobConfig {

    private Long id;
    private String jobName;
    private String jobClass;
    private String jarPath;
    /** 启动时拼接到命令行的额外参数，例如 {@code --sql-dir sql/xxx --kafka.bootstrap ...}。 */
    private String programArgs;
    /** 0 表示使用集群默认并行度；正整数表示提交时显式指定。 */
    private Integer parallelism;
    /** 调用 {@code stop} 端点触发 savepoint 时使用的目录。 */
    private String savepointDir;
    /** jar 上传 Flink 集群后返回的 jarId，会被缓存到此字段。 */
    private String flinkJarId;
    /** 最近一次提交得到的 Flink jobId，用于后续 stop / cancel。 */
    private String lastJobId;
    private Integer enabled;
    private LocalDateTime createTime;
    private LocalDateTime updateTime;

    public Long getId() {
        return id;
    }

    public void setId(Long id) {
        this.id = id;
    }

    public String getJobName() {
        return jobName;
    }

    public void setJobName(String jobName) {
        this.jobName = jobName;
    }

    public String getJobClass() {
        return jobClass;
    }

    public void setJobClass(String jobClass) {
        this.jobClass = jobClass;
    }

    public String getJarPath() {
        return jarPath;
    }

    public void setJarPath(String jarPath) {
        this.jarPath = jarPath;
    }

    public String getProgramArgs() {
        return programArgs;
    }

    public void setProgramArgs(String programArgs) {
        this.programArgs = programArgs;
    }

    public Integer getParallelism() {
        return parallelism;
    }

    public void setParallelism(Integer parallelism) {
        this.parallelism = parallelism;
    }

    public String getSavepointDir() {
        return savepointDir;
    }

    public void setSavepointDir(String savepointDir) {
        this.savepointDir = savepointDir;
    }

    public String getFlinkJarId() {
        return flinkJarId;
    }

    public void setFlinkJarId(String flinkJarId) {
        this.flinkJarId = flinkJarId;
    }

    public String getLastJobId() {
        return lastJobId;
    }

    public void setLastJobId(String lastJobId) {
        this.lastJobId = lastJobId;
    }

    public Integer getEnabled() {
        return enabled;
    }

    public void setEnabled(Integer enabled) {
        this.enabled = enabled;
    }

    public LocalDateTime getCreateTime() {
        return createTime;
    }

    public void setCreateTime(LocalDateTime createTime) {
        this.createTime = createTime;
    }

    public LocalDateTime getUpdateTime() {
        return updateTime;
    }

    public void setUpdateTime(LocalDateTime updateTime) {
        this.updateTime = updateTime;
    }
}
