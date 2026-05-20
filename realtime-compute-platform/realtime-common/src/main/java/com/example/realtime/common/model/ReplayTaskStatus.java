package com.example.realtime.common.model;

/**
 * 重放任务状态机。
 *
 * <pre>
 *   NEW ──► RUNNING ──► DONE
 *            │
 *            └──► FAILED ──► (人工 reset) ──► NEW
 *
 *   NEW ──► CANCELED（人工取消）
 * </pre>
 */
public enum ReplayTaskStatus {

    /** 新建，待 worker 调度。 */
    NEW,
    /** worker 已认领并正在重放。 */
    RUNNING,
    /** 重放成功并完成全部 offset 区间。 */
    DONE,
    /** 重放失败（重试用尽 / Kafka 连接异常等）。 */
    FAILED,
    /** 人工取消。 */
    CANCELED;

    public static ReplayTaskStatus parse(String text) {
        if (text == null || text.isEmpty()) {
            throw new IllegalArgumentException("status 不能为空");
        }
        return ReplayTaskStatus.valueOf(text.trim().toUpperCase());
    }
}
