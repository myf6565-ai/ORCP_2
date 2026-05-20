package com.example.realtime.flink;

import org.apache.flink.api.java.utils.ParameterTool;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.InputStream;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;

/**
 * 作业参数工具类。
 *
 * <p>将命令行参数与作业目录下的 {@code job.properties} 默认值合并：
 * 命中命令行优先，未命中再回退到默认值，便于一份 jar 在多环境复用。</p>
 */
public final class JobParameters {

    private static final Logger log = LoggerFactory.getLogger(JobParameters.class);

    private JobParameters() {
    }

    /**
     * 合并命令行参数与默认 properties。
     *
     * @param args            作业 main 方法接收到的命令行参数
     * @param defaultResource classpath 上的默认 properties 路径，可为 {@code null}
     * @return 合并后的 ParameterTool
     */
    public static ParameterTool load(String[] args, String defaultResource) {
        Map<String, String> merged = new HashMap<String, String>();

        if (defaultResource != null) {
            Properties defaults = loadResource(defaultResource);
            for (String key : defaults.stringPropertyNames()) {
                merged.put(key, defaults.getProperty(key));
            }
            log.info("加载默认参数 resource={} 共 {} 项", defaultResource, defaults.size());
        }

        ParameterTool fromArgs = ParameterTool.fromArgs(args == null ? new String[0] : args);
        merged.putAll(fromArgs.toMap());

        log.info("最终生效参数: {}", merged);
        return ParameterTool.fromMap(merged);
    }

    /**
     * 加载 classpath 上的 properties 文件。文件不存在时返回空 Properties。
     */
    public static Properties loadResource(String resourcePath) {
        Properties props = new Properties();
        ClassLoader cl = Thread.currentThread().getContextClassLoader();
        if (cl == null) {
            cl = JobParameters.class.getClassLoader();
        }
        try (InputStream is = cl.getResourceAsStream(resourcePath)) {
            if (is == null) {
                log.warn("classpath 中找不到默认参数文件: {}", resourcePath);
                return props;
            }
            props.load(is);
            return props;
        } catch (Exception ex) {
            throw new RuntimeException("加载默认参数失败: " + resourcePath, ex);
        }
    }
}
