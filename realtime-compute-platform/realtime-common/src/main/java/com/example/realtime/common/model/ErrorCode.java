package com.example.realtime.common.model;

/**
 * 各模块统一使用的错误码。
 */
public enum ErrorCode {

    /** 成功。 */
    SUCCESS("0", "成功"),
    /** 请求参数非法。 */
    INVALID_PARAM("400", "请求参数非法"),
    /** 资源不存在。 */
    NOT_FOUND("404", "资源不存在"),
    /** 服务内部错误。 */
    INTERNAL_ERROR("500", "服务内部错误"),

    /** Kafka 消息解析失败。 */
    KAFKA_PARSE_ERROR("1001", "Kafka 消息解析失败"),
    /** Kafka 消息处理失败。 */
    KAFKA_APPLY_ERROR("1002", "Kafka 消息处理失败"),

    /** 数据库错误。 */
    DB_ERROR("2001", "数据库错误"),
    /** 死信记录不存在。 */
    DEAD_LETTER_NOT_FOUND("2002", "死信记录不存在"),

    /** Flink REST API 调用失败。 */
    FLINK_REST_ERROR("3001", "Flink REST API 调用失败");

    private final String code;
    private final String message;

    ErrorCode(String code, String message) {
        this.code = code;
        this.message = message;
    }

    public String getCode() {
        return code;
    }

    public String getMessage() {
        return message;
    }
}
