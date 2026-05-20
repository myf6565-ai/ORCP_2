package com.example.realtime.ingestion.controller;

import com.example.realtime.common.model.DeadLetter;
import com.example.realtime.common.model.DeadLetterStatus;
import com.example.realtime.common.model.Result;
import com.example.realtime.ingestion.service.DeadLetterService;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;

/**
 * 死信记录管理接口。
 *
 * <p>异常由 {@link com.example.realtime.ingestion.web.GlobalExceptionHandler}
 * 统一处理，本类只关心成功路径。</p>
 */
@RestController
@RequestMapping("/api/ingestion/dead-letters")
public class DeadLetterController {

    private final DeadLetterService deadLetterService;

    public DeadLetterController(DeadLetterService deadLetterService) {
        this.deadLetterService = deadLetterService;
    }

    /**
     * 分页查询死信记录。
     */
    @GetMapping
    public Result<List<DeadLetter>> list(
            @RequestParam(value = "status", required = false) String status,
            @RequestParam(value = "page", defaultValue = "1") int page,
            @RequestParam(value = "pageSize", defaultValue = "20") int pageSize) {
        return Result.ok(deadLetterService.query(status, page, pageSize));
    }

    /**
     * 更新指定死信记录的状态。
     */
    @PostMapping("/{id}/status")
    public Result<Integer> updateStatus(@PathVariable("id") long id,
                                        @RequestBody Map<String, String> body) {
        String raw = body == null ? null : body.get("status");
        DeadLetterStatus status = DeadLetterStatus.parse(raw);
        return Result.ok(deadLetterService.updateStatus(id, status.name()));
    }
}
