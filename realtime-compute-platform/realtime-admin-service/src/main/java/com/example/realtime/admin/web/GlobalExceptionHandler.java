package com.example.realtime.admin.web;

import com.example.realtime.common.web.BaseExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

/**
 * admin-service 的全局异常处理：直接复用 {@link BaseExceptionHandler}。
 */
@RestControllerAdvice
public class GlobalExceptionHandler extends BaseExceptionHandler {
}
