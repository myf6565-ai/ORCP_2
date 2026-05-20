package com.example.realtime.common.util;

import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;

/**
 * 兼容 Java 1.8 的日期时间工具类。
 *
 * <p>所有 Formatter 实例均为不可变且线程安全。</p>
 */
public final class DateTimeUtils {

    /** 标准日期时间格式：yyyy-MM-dd HH:mm:ss。 */
    public static final DateTimeFormatter DATETIME_FORMATTER =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    /** 标准日期格式：yyyy-MM-dd。 */
    public static final DateTimeFormatter DATE_FORMATTER =
            DateTimeFormatter.ofPattern("yyyy-MM-dd");

    private DateTimeUtils() {
    }

    /**
     * 将 LocalDateTime 格式化为字符串。
     */
    public static String format(LocalDateTime dt) {
        return dt == null ? null : DATETIME_FORMATTER.format(dt);
    }

    /**
     * 将字符串解析为 LocalDateTime。
     */
    public static LocalDateTime parse(String text) {
        if (text == null || text.isEmpty()) {
            return null;
        }
        return LocalDateTime.parse(text, DATETIME_FORMATTER);
    }

    /**
     * 将日期字符串转换为 SQL Timestamp。
     */
    public static Timestamp toSqlTimestamp(String text) {
        LocalDateTime ldt = parse(text);
        return ldt == null ? null : Timestamp.valueOf(ldt);
    }

    /**
     * 将毫秒时间戳转换为 SQL Timestamp。
     */
    public static Timestamp toSqlTimestamp(Long epochMs) {
        if (epochMs == null) {
            return null;
        }
        LocalDateTime ldt = LocalDateTime.ofInstant(
                java.time.Instant.ofEpochMilli(epochMs),
                ZoneId.systemDefault());
        return Timestamp.valueOf(ldt);
    }
}
