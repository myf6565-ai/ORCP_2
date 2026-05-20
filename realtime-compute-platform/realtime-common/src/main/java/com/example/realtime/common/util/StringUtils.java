package com.example.realtime.common.util;

/**
 * 最小化的字符串工具类。
 *
 * <p>故意不依赖 spring-core，使本模块也可被 Flink 作业模块使用，避免引入 Spring 依赖。</p>
 */
public final class StringUtils {

    private StringUtils() {
    }

    /** 判断字符串是否为空（null 或长度为 0）。 */
    public static boolean isEmpty(String s) {
        return s == null || s.isEmpty();
    }

    /** 判断字符串是否非空。 */
    public static boolean isNotEmpty(String s) {
        return !isEmpty(s);
    }

    /** 判断字符串是否为空白（null、空串或仅包含空白字符）。 */
    public static boolean isBlank(String s) {
        if (s == null || s.isEmpty()) {
            return true;
        }
        for (int i = 0; i < s.length(); i++) {
            if (!Character.isWhitespace(s.charAt(i))) {
                return false;
            }
        }
        return true;
    }

    /** 判断字符串是否非空白。 */
    public static boolean isNotBlank(String s) {
        return !isBlank(s);
    }

    /** 当字符串为空白时返回默认值。 */
    public static String defaultIfBlank(String s, String defaultValue) {
        return isBlank(s) ? defaultValue : s;
    }

    /** 截断字符串到指定最大长度。 */
    public static String truncate(String s, int max) {
        if (s == null) {
            return null;
        }
        return s.length() <= max ? s : s.substring(0, max);
    }
}
