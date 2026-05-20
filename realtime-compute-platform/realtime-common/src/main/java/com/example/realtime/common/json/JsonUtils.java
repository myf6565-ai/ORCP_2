package com.example.realtime.common.json;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;

/**
 * Jackson {@link ObjectMapper} 的轻量封装。
 *
 * <p>主要用于 Spring 依赖注入不可用的场景（例如 Flink 作业、纯静态工具方法）。
 * Spring 容器中的组件应继续使用框架自动配置的 ObjectMapper，以便统一遵循应用配置。</p>
 */
public final class JsonUtils {

    /** 全局共享的 ObjectMapper 实例。 */
    private static final ObjectMapper MAPPER = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);

    private JsonUtils() {
    }

    /**
     * 暴露内部的 ObjectMapper，便于扩展使用。
     */
    public static ObjectMapper mapper() {
        return MAPPER;
    }

    /**
     * 将对象序列化为 JSON 字符串，{@code null} 输入返回 {@code null}。
     */
    public static String toJson(Object value) {
        if (value == null) {
            return null;
        }
        try {
            return MAPPER.writeValueAsString(value);
        } catch (JsonProcessingException e) {
            throw new RuntimeException("toJson 失败", e);
        }
    }

    /**
     * 将 JSON 字符串反序列化为指定类型对象。
     */
    public static <T> T fromJson(String json, Class<T> clazz) {
        if (json == null || json.isEmpty()) {
            return null;
        }
        try {
            return MAPPER.readValue(json, clazz);
        } catch (Exception e) {
            throw new RuntimeException("fromJson 失败", e);
        }
    }

    /**
     * 将 JSON 字符串反序列化为指定泛型类型对象。
     */
    public static <T> T fromJson(String json, TypeReference<T> typeRef) {
        if (json == null || json.isEmpty()) {
            return null;
        }
        try {
            return MAPPER.readValue(json, typeRef);
        } catch (Exception e) {
            throw new RuntimeException("fromJson 失败", e);
        }
    }
}
