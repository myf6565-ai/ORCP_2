package com.example.realtime.flink;

import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 通用 Flink SQL 作业入口。
 *
 * <p>新增 ADS 场景的零 Java 代码做法：</p>
 * <ol>
 *   <li>在 {@code resources/sql/<scenario>/} 下放 SQL 文件，文件名按
 *       {@code source_*.sql / sink_*.sql / insert_*.sql} 命名以保证字典序。</li>
 *   <li>同目录放 {@code job.properties} 提供占位符的默认值。</li>
 *   <li>提交作业时指定 {@code --sql-dir sql/<scenario>}，其它环境变量
 *       通过 {@code --kafka.bootstrap=...} 等命令行参数覆盖。</li>
 * </ol>
 *
 * <p>命令行示例：</p>
 * <pre>
 *   flink run -d \
 *     -c com.example.realtime.flink.GenericSqlJob \
 *     realtime-flink-jobs.jar \
 *     --sql-dir sql/order_city_minute \
 *     --kafka.bootstrap kafka1:9092
 * </pre>
 */
public class GenericSqlJob {

    private static final Logger log = LoggerFactory.getLogger(GenericSqlJob.class);

    public static void main(String[] args) throws Exception {
        // 1. 先用一份临时 ParameterTool 解析 sql-dir，再加载该目录下默认参数
        ParameterTool argsOnly = ParameterTool.fromArgs(args == null ? new String[0] : args);
        String sqlDir = argsOnly.getRequired("sql-dir");
        String defaults = sqlDir.endsWith("/")
                ? sqlDir + "job.properties"
                : sqlDir + "/job.properties";

        // 2. 合并默认参数 + 命令行参数
        ParameterTool params = JobParameters.load(args, defaults);

        // 3. 流式环境与 checkpoint
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        long cpInterval = params.getLong("checkpoint.interval.ms", 60_000L);
        long cpTimeout = params.getLong("checkpoint.timeout.ms", 300_000L);
        long cpMinPause = params.getLong("checkpoint.min.pause.ms", 30_000L);

        env.enableCheckpointing(cpInterval);
        CheckpointConfig cpCfg = env.getCheckpointConfig();
        cpCfg.setCheckpointTimeout(cpTimeout);
        cpCfg.setMinPauseBetweenCheckpoints(cpMinPause);
        cpCfg.setMaxConcurrentCheckpoints(1);
        cpCfg.setExternalizedCheckpointCleanup(
                CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);

        env.getConfig().setGlobalJobParameters(params);

        // 4. 创建 Table 环境
        EnvironmentSettings settings = EnvironmentSettings.newInstance()
                .inStreamingMode()
                .build();
        StreamTableEnvironment tableEnv = StreamTableEnvironment.create(env, settings);

        // 5. 按目录批量执行
        log.info("启动通用 SQL 作业 sqlDir={}", sqlDir);
        FlinkSqlExecutor.executeFromDirectory(tableEnv, sqlDir, params);
    }
}
