package com.example.realtime.admin.mapper;

import com.example.realtime.common.model.JobConfig;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

import java.util.List;

/**
 * {@code realtime_job_config} 的 MyBatis Mapper。
 */
@Mapper
public interface JobConfigMapper {

    /** 查询全部 job 配置（管理列表使用）。 */
    List<JobConfig> findAll();

    /** 按主键查询。 */
    JobConfig findById(@Param("id") Long id);

    /** 按作业名查询，admin start/stop 接口使用。 */
    JobConfig findByName(@Param("jobName") String jobName);

    /**
     * 写回最近一次提交的 Flink runtime 信息（jarId、jobId）。
     * @param id          job_config 主键
     * @param flinkJarId  上传得到的 jarId，可能为 null
     * @param lastJobId   提交得到的 jobId，可能为 null
     */
    int updateRuntimeInfo(@Param("id") Long id,
                          @Param("flinkJarId") String flinkJarId,
                          @Param("lastJobId") String lastJobId);

    /**
     * 清空 runtime 信息（stop / cancel 完成后调用）。
     */
    int clearRuntimeInfo(@Param("id") Long id);
}
