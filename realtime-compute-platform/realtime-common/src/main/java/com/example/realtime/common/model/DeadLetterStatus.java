package com.example.realtime.common.model;

/**
 * 死信记录状态。
 */
public enum DeadLetterStatus {

    /** 新建，尚未处理。 */
    NEW,
    /** 已处理。 */
    PROCESSED,
    /** 已忽略。 */
    IGNORED;

    /**
     * 严格解析：非法状态抛 {@link IllegalArgumentException}。
     */
    public static DeadLetterStatus parse(String text) {
        if (text == null || text.isEmpty()) {
            throw new IllegalArgumentException("status 不能为空");
        }
        return DeadLetterStatus.valueOf(text.trim().toUpperCase());
    }
}
