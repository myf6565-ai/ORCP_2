package com.example.realtime.flink;

import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * 加载并执行打包在 jar 内 SQL 资源文件的辅助类。
 *
 * <p>支持两种粒度：单文件执行、按目录批量执行。两种方式都会先用
 * {@link ParameterTool} 替换 {@code ${...}} 占位符，再交给
 * {@link StreamTableEnvironment#executeSql(String)}。</p>
 */
public final class FlinkSqlExecutor {

    private static final Logger log = LoggerFactory.getLogger(FlinkSqlExecutor.class);

    /** 占位符匹配：${key}，key 允许字母、数字、点、下划线、连字符。 */
    private static final Pattern PLACEHOLDER = Pattern.compile("\\$\\{([A-Za-z0-9_.\\-]+)\\}");

    private FlinkSqlExecutor() {
    }

    /**
     * 从 classpath 加载 UTF-8 编码的 SQL 资源（不做占位符替换）。
     */
    public static String loadSql(String resourcePath) {
        ClassLoader cl = currentClassLoader();
        try (InputStream is = cl.getResourceAsStream(resourcePath)) {
            if (is == null) {
                throw new IllegalArgumentException("classpath 中找不到 SQL 文件: " + resourcePath);
            }
            return readAll(is);
        } catch (Exception e) {
            throw new RuntimeException("加载 SQL 文件失败: " + resourcePath, e);
        }
    }

    /**
     * 加载 SQL 并替换其中的 {@code ${key}} 占位符。
     *
     * @param resourcePath classpath 路径
     * @param params       参数集，{@code null} 表示不替换
     */
    public static String loadSql(String resourcePath, ParameterTool params) {
        String raw = loadSql(resourcePath);
        return params == null ? raw : resolvePlaceholders(raw, params);
    }

    /**
     * 加载并执行 classpath 上的单条 SQL 语句。
     */
    public static TableResult executeFromResource(StreamTableEnvironment tableEnv,
                                                  String resourcePath,
                                                  ParameterTool params) {
        String sql = loadSql(resourcePath, params).trim();
        if (sql.endsWith(";")) {
            sql = sql.substring(0, sql.length() - 1);
        }
        log.info("执行 SQL 资源={} 语句=\n{}", resourcePath, sql);
        return tableEnv.executeSql(sql);
    }

    /**
     * 按目录批量执行 SQL 文件。
     *
     * <p>执行顺序按文件名字典序：约定使用 {@code source_*.sql / sink_*.sql /
     * insert_*.sql} 命名，确保 source/sink 先于 insert 注册。{@code .properties}
     * 等非 SQL 文件会被自动忽略。</p>
     *
     * @param tableEnv  目标 Table 环境
     * @param sqlDir    classpath 目录路径，例如 {@code sql/order_city_minute}
     * @param params    参数集
     */
    public static void executeFromDirectory(StreamTableEnvironment tableEnv,
                                            String sqlDir,
                                            ParameterTool params) {
        List<String> files = listSqlFiles(sqlDir);
        if (files.isEmpty()) {
            throw new IllegalStateException("SQL 目录为空或不存在: " + sqlDir);
        }
        log.info("准备依次执行 {} 条 SQL，目录={}", files.size(), sqlDir);
        for (String name : files) {
            executeFromResource(tableEnv, sqlDir + "/" + name, params);
        }
    }

    /**
     * 列出 classpath 上某目录中的 *.sql 文件，按字典序排序。
     *
     * <p>仅支持 jar / 文件系统两种 classpath 形式，足以覆盖 {@code flink run}
     * 的本地调试和 jar 提交两种场景。</p>
     */
    static List<String> listSqlFiles(String sqlDir) {
        ClassLoader cl = currentClassLoader();
        URL dirUrl = cl.getResource(sqlDir);
        if (dirUrl == null) {
            return Collections.emptyList();
        }

        List<String> result = new ArrayList<String>();
        String protocol = dirUrl.getProtocol();
        try {
            if ("file".equals(protocol)) {
                java.io.File dir = new java.io.File(dirUrl.toURI());
                java.io.File[] entries = dir.listFiles();
                if (entries != null) {
                    for (java.io.File f : entries) {
                        if (f.isFile() && f.getName().endsWith(".sql")) {
                            result.add(f.getName());
                        }
                    }
                }
            } else if ("jar".equals(protocol)) {
                String spec = dirUrl.getFile();
                int sep = spec.indexOf("!/");
                String jarPath = spec.substring("file:".length(), sep);
                String entryPrefix = spec.substring(sep + 2);
                if (!entryPrefix.endsWith("/")) {
                    entryPrefix = entryPrefix + "/";
                }
                try (java.util.jar.JarFile jar = new java.util.jar.JarFile(
                        java.net.URLDecoder.decode(jarPath, "UTF-8"))) {
                    java.util.Enumeration<java.util.jar.JarEntry> en = jar.entries();
                    while (en.hasMoreElements()) {
                        java.util.jar.JarEntry entry = en.nextElement();
                        String name = entry.getName();
                        if (!entry.isDirectory()
                                && name.startsWith(entryPrefix)
                                && name.endsWith(".sql")) {
                            String rel = name.substring(entryPrefix.length());
                            // 仅取直接子文件，跳过更深层级
                            if (!rel.contains("/")) {
                                result.add(rel);
                            }
                        }
                    }
                }
            } else {
                throw new IllegalStateException("不支持的 classpath 协议: " + protocol);
            }
        } catch (Exception ex) {
            throw new RuntimeException("枚举 SQL 目录失败: " + sqlDir, ex);
        }

        Collections.sort(result);
        return result;
    }

    /**
     * 替换 {@code ${key}} 占位符。占位符未定义时直接抛错，避免静默写入空字符串。
     */
    static String resolvePlaceholders(String text, ParameterTool params) {
        Matcher m = PLACEHOLDER.matcher(text);
        StringBuffer sb = new StringBuffer();
        while (m.find()) {
            String key = m.group(1);
            if (!params.has(key)) {
                throw new IllegalArgumentException("SQL 占位符未提供值: ${" + key + "}");
            }
            String value = params.get(key);
            // Matcher.appendReplacement 会把 $ 和 \ 当作引用，先转义
            m.appendReplacement(sb, Matcher.quoteReplacement(value));
        }
        m.appendTail(sb);
        return sb.toString();
    }

    private static ClassLoader currentClassLoader() {
        ClassLoader cl = Thread.currentThread().getContextClassLoader();
        return cl != null ? cl : FlinkSqlExecutor.class.getClassLoader();
    }

    private static String readAll(InputStream is) throws java.io.IOException {
        StringBuilder sb = new StringBuilder();
        try (BufferedReader reader = new BufferedReader(
                new InputStreamReader(is, StandardCharsets.UTF_8))) {
            String line;
            while ((line = reader.readLine()) != null) {
                sb.append(line).append('\n');
            }
        }
        return sb.toString();
    }
}
