package com.example.realtime.common.model;

/**
 * 统一的 REST 接口返回结构。
 *
 * @param <T> 业务数据类型
 */
public class Result<T> {

    /** 是否成功。 */
    private boolean success;

    /** 错误码，成功时为 "0"。 */
    private String code;

    /** 描述信息。 */
    private String message;

    /** 业务数据。 */
    private T data;

    /**
     * 构造一个成功的响应。
     */
    public static <T> Result<T> ok(T data) {
        Result<T> result = new Result<T>();
        result.setSuccess(true);
        result.setCode("0");
        result.setMessage("success");
        result.setData(data);
        return result;
    }

    /**
     * 构造一个不带数据的成功响应。
     */
    public static <T> Result<T> ok() {
        return ok(null);
    }

    /**
     * 根据错误码和错误描述构造失败响应。
     */
    public static <T> Result<T> fail(String code, String message) {
        Result<T> result = new Result<T>();
        result.setSuccess(false);
        result.setCode(code);
        result.setMessage(message);
        return result;
    }

    /**
     * 根据 {@link ErrorCode} 枚举构造失败响应。
     */
    public static <T> Result<T> fail(ErrorCode errorCode) {
        return fail(errorCode.getCode(), errorCode.getMessage());
    }

    public boolean isSuccess() {
        return success;
    }

    public void setSuccess(boolean success) {
        this.success = success;
    }

    public String getCode() {
        return code;
    }

    public void setCode(String code) {
        this.code = code;
    }

    public String getMessage() {
        return message;
    }

    public void setMessage(String message) {
        this.message = message;
    }

    public T getData() {
        return data;
    }

    public void setData(T data) {
        this.data = data;
    }
}
