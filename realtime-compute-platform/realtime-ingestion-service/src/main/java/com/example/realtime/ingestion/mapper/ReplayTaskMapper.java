package com.example.realtime.ingestion.mapper;

import com.example.realtime.common.model.ReplayTask;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

import java.util.List;

/**
 * {@code realtime_replay_task} 的 MyBatis Mapper。
 *
 * <p>除了基础 CRUD，还提供 worker 调度需要的几个原子状态变迁方法：
 * 抢占（NEW→RUNNING）、完成（RUNNING→DONE）、失败（RUNNING→FAILED）、
 * 重置失败任务（FAILED→NEW）、人工取消（NEW→CANCELED）。</p>
 */
@Mapper
public interface ReplayTaskMapper {

    int insert(ReplayTask task);

    List<ReplayTask> queryAll(@Param("limit") int limit,
                              @Param("offset") int offset);

    /** 按 id 查询，worker 抢占后用于读取最新 attempts。 */
    ReplayTask findById(@Param("id") long id);

    /**
     * 取出最早 N 条 NEW 任务（worker 调度用）。
     */
    List<ReplayTask> findPendingForClaim(@Param("limit") int limit);

    /**
     * 抢占任务：NEW → RUNNING，使用乐观状态条件保证并发下只有一个 worker 能成功。
     *
     * @return 影响行数；1 表示抢占成功，0 表示已被其它 worker 抢走。
     */
    int claim(@Param("id") long id);

    /** 完成：RUNNING → DONE。 */
    int markDone(@Param("id") long id);

    /** 失败：RUNNING → FAILED，记录错误信息与累计 attempts。 */
    int markFailed(@Param("id") long id,
                   @Param("errorMsg") String errorMsg);

    /** 人工或接口重置：FAILED → NEW，重新进入调度。 */
    int reset(@Param("id") long id);

    /** 人工取消：NEW → CANCELED；RUNNING 任务不允许取消。 */
    int cancel(@Param("id") long id);
}
