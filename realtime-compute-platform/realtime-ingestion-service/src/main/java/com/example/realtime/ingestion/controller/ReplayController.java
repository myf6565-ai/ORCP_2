package com.example.realtime.ingestion.controller;

import com.example.realtime.common.model.ReplayTask;
import com.example.realtime.common.model.Result;
import com.example.realtime.ingestion.service.ReplayService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import javax.validation.Valid;
import javax.validation.constraints.Min;
import javax.validation.constraints.NotBlank;
import java.util.List;

/**
 * Kafka 重放任务接口。
 *
 * <p>请求参数校验通过 Bean Validation 完成，业务异常由
 * {@link com.example.realtime.ingestion.web.GlobalExceptionHandler} 统一兜底。</p>
 */
@RestController
@RequestMapping("/api/ingestion/replay-tasks")
public class ReplayController {

    private final ReplayService replayService;

    public ReplayController(ReplayService replayService) {
        this.replayService = replayService;
    }

    /**
     * 创建一个 Kafka 重放任务。
     */
    @PostMapping
    public Result<Integer> create(@RequestBody @Valid ReplayTaskRequest request) {
        int rows = replayService.createTask(
                request.getTopic(),
                request.getPartitionId(),
                request.getStartOffset(),
                request.getEndOffset());
        return Result.ok(rows);
    }

    /**
     * 分页查询所有重放任务。
     */
    @GetMapping
    public Result<List<ReplayTask>> list(
            @RequestParam(value = "page", defaultValue = "1") int page,
            @RequestParam(value = "pageSize", defaultValue = "20") int pageSize) {
        return Result.ok(replayService.listTasks(page, pageSize));
    }

    /**
     * 把一条 FAILED 任务重置为 NEW，等待 worker 重新调度。
     */
    @PostMapping("/{id}/reset")
    public Result<Integer> reset(@PathVariable("id") long id) {
        return Result.ok(replayService.resetTask(id));
    }

    /**
     * 取消一条 NEW 任务。RUNNING 中的任务不允许取消。
     */
    @PostMapping("/{id}/cancel")
    public Result<Integer> cancel(@PathVariable("id") long id) {
        return Result.ok(replayService.cancelTask(id));
    }

    /**
     * 创建重放任务的请求体。
     */
    public static class ReplayTaskRequest {

        @NotBlank(message = "topic 不能为空")
        private String topic;

        @Min(value = 0, message = "partitionId 不能为负数")
        private int partitionId;

        @Min(value = 0, message = "startOffset 不能为负数")
        private long startOffset;

        @Min(value = 0, message = "endOffset 不能为负数")
        private long endOffset;

        public String getTopic() {
            return topic;
        }

        public void setTopic(String topic) {
            this.topic = topic;
        }

        public int getPartitionId() {
            return partitionId;
        }

        public void setPartitionId(int partitionId) {
            this.partitionId = partitionId;
        }

        public long getStartOffset() {
            return startOffset;
        }

        public void setStartOffset(long startOffset) {
            this.startOffset = startOffset;
        }

        public long getEndOffset() {
            return endOffset;
        }

        public void setEndOffset(long endOffset) {
            this.endOffset = endOffset;
        }
    }
}
