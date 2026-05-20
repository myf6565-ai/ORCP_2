package com.example.realtime.common.web;

import com.example.realtime.common.exception.BizException;
import com.example.realtime.common.model.ErrorCode;
import com.example.realtime.common.model.Result;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.validation.BindException;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;

/**
 * 通用异常处理基类。
 *
 * <p>各服务通过一个一行 {@code @RestControllerAdvice} 子类继承本类即可获得
 * 统一的异常→{@link Result} 映射，避免在每个 Controller 里写 try/catch。</p>
 *
 * <p>覆盖优先级（自上而下）：</p>
 * <ol>
 *   <li>{@link BizException} / {@link com.example.realtime.common.exception.ErrorCodeException}</li>
 *   <li>参数校验失败：{@link MethodArgumentNotValidException} / {@link BindException}</li>
 *   <li>非法参数：{@link IllegalArgumentException} / {@link MethodArgumentTypeMismatchException}</li>
 *   <li>兜底：其它任何 {@link Exception}</li>
 * </ol>
 */
public abstract class BaseExceptionHandler {

    protected final Logger log = LoggerFactory.getLogger(getClass());

    @ExceptionHandler(BizException.class)
    public ResponseEntity<Result<Void>> handleBiz(BizException ex) {
        log.warn("业务异常 code={} msg={}", ex.getCode(), ex.getMessage());
        return ResponseEntity.ok(Result.fail(ex.getCode(), ex.getMessage()));
    }

    @ExceptionHandler({MethodArgumentNotValidException.class, BindException.class})
    public ResponseEntity<Result<Void>> handleValidation(Exception ex) {
        String msg = extractFirstFieldError(ex);
        log.warn("参数校验失败: {}", msg);
        return ResponseEntity.status(HttpStatus.BAD_REQUEST)
                .body(Result.<Void>fail(ErrorCode.INVALID_PARAM.getCode(), msg));
    }

    @ExceptionHandler({IllegalArgumentException.class, MethodArgumentTypeMismatchException.class})
    public ResponseEntity<Result<Void>> handleBadRequest(Exception ex) {
        log.warn("非法请求: {}", ex.getMessage());
        return ResponseEntity.status(HttpStatus.BAD_REQUEST)
                .body(Result.<Void>fail(ErrorCode.INVALID_PARAM.getCode(),
                        ex.getMessage() == null ? "非法参数" : ex.getMessage()));
    }

    @ExceptionHandler(Exception.class)
    public ResponseEntity<Result<Void>> handleAny(Exception ex) {
        log.error("未处理异常", ex);
        return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                .body(Result.<Void>fail(ErrorCode.INTERNAL_ERROR.getCode(),
                        ex.getMessage() == null ? "服务内部错误" : ex.getMessage()));
    }

    private static String extractFirstFieldError(Exception ex) {
        if (ex instanceof MethodArgumentNotValidException) {
            MethodArgumentNotValidException e = (MethodArgumentNotValidException) ex;
            if (e.getBindingResult().getFieldError() != null) {
                return e.getBindingResult().getFieldError().getDefaultMessage();
            }
        }
        if (ex instanceof BindException) {
            BindException e = (BindException) ex;
            if (e.getBindingResult().getFieldError() != null) {
                return e.getBindingResult().getFieldError().getDefaultMessage();
            }
        }
        return ex.getMessage() == null ? "参数校验失败" : ex.getMessage();
    }
}
