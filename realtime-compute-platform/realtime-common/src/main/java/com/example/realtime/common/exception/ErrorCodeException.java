package com.example.realtime.common.exception;

import com.example.realtime.common.model.ErrorCode;

/**
 * 与预定义 {@link ErrorCode} 绑定的业务异常。
 */
public class ErrorCodeException extends BizException {

    private static final long serialVersionUID = 1L;

    public ErrorCodeException(ErrorCode errorCode) {
        super(errorCode.getCode(), errorCode.getMessage());
    }

    public ErrorCodeException(ErrorCode errorCode, String detail) {
        super(errorCode.getCode(), errorCode.getMessage() + ": " + detail);
    }

    public ErrorCodeException(ErrorCode errorCode, String detail, Throwable cause) {
        super(errorCode.getCode(), errorCode.getMessage() + ": " + detail, cause);
    }
}
