package com.example.realtime.ingestion.service;

import com.example.realtime.common.model.ReplayTask;
import com.example.realtime.ingestion.mapper.ReplayTaskMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.List;

/**
 * 重放任务管理服务。
 *
 * <p>负责重放任务的创建、查询、人工状态变更（reset / cancel）；
 * 实际的重放执行由 {@link com.example.realtime.ingestion.replay.ReplayWorker}
 * 在后台调度完成，对调用方透明。</p>
 */
@Service
public class ReplayService {

    private static final Logger log = LoggerFactory.getLogger(ReplayService.class);

    private final ReplayTaskMapper replayTaskMapper;

    public ReplayService(ReplayTaskMapper replayTaskMapper) {
        this.replayTaskMapper = replayTaskMapper;
    }

    /**
     * 新建一个重放任务，状态为 NEW，等待 worker 调度。
     */
    public int createTask(String topic, int partitionId, long startOffset, long endOffset) {
        if (topic == null || topic.isEmpty()) {
            throw new IllegalArgumentException("topic 不能为空");
        }
        if (endOffset < startOffset) {
            throw new IllegalArgumentException("endOffset 必须大于等于 startOffset");
        }

        ReplayTask task = new ReplayTask();
        task.setTopic(topic);
        task.setPartitionId(partitionId);
        task.setStartOffset(startOffset);
        task.setEndOffset(endOffset);
        int rows = replayTaskMapper.insert(task);

        log.info("创建重放任务 id={} topic={} partition={} startOffset={} endOffset={}",
                task.getId(), topic, partitionId, startOffset, endOffset);
        return rows;
    }

    /**
     * 分页查询全部重放任务。
     */
    public List<ReplayTask> listTasks(int page, int pageSize) {
        int safePage = page < 1 ? 1 : page;
        int safeSize = pageSize < 1 ? 20 : Math.min(pageSize, 200);
        int offset = (safePage - 1) * safeSize;
        return replayTaskMapper.queryAll(safeSize, offset);
    }

    /**
     * 重置一条 FAILED 任务为 NEW，让 worker 重新调度。
     *
     * @return 影响行数；0 表示任务不存在或当前状态不是 FAILED
     */
    public int resetTask(long id) {
        int rows = replayTaskMapper.reset(id);
        log.info("重置重放任务 id={} affectedRows={}", id, rows);
        return rows;
    }

    /**
     * 取消一条 NEW 状态的任务。RUNNING 中的任务不允许取消，须等执行结束后处理。
     *
     * @return 影响行数；0 表示任务不存在或当前状态不是 NEW
     */
    public int cancelTask(long id) {
        int rows = replayTaskMapper.cancel(id);
        log.info("取消重放任务 id={} affectedRows={}", id, rows);
        return rows;
    }
}
