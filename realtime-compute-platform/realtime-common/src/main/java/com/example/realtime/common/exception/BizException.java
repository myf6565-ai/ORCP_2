package com.example.realtime.common.exception;

/**
 * 通用业务异常。
 *
 * <p>携带错误码，便于 Controller 层统一转换为 {@link com.example.realtime.common.model.Result} 返回给调用方。</p>
 */
public class BizException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    /** 错误码。 */
    private final String code;

    public BizException(String code, String message) {
        super(message);
        this.code = code;
    }

    public BizException(String code, String message, Throwable cause) {
        super(message, cause);
        this.code = code;
    }

    public String getCode() {
        return code;
    }
}
