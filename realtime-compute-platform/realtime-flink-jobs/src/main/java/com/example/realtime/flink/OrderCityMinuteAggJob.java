package com.example.realtime.flink;

/**
 * 分钟级城市订单聚合作业。
 *
 * <p>逻辑全部表达为 SQL，存放于 {@code resources/sql/order_city_minute/}。
 * 本类只是 {@link GenericSqlJob} 的薄包装，保留独立主类名以便：</p>
 * <ul>
 *   <li>{@code realtime_job_config} 种子数据无需修改；</li>
 *   <li>历史的 {@code submit-flink-job.sh} 脚本可以继续直接运行；</li>
 *   <li>Flink Web UI 上的作业名清晰可读。</li>
 * </ul>
 */
public class OrderCityMinuteAggJob {

    /** 作业 SQL 目录。 */
    public static final String SQL_DIR = "sql/order_city_minute";

    public static void main(String[] args) throws Exception {
        // 把目录参数注入到命令行参数最前面，再交给 GenericSqlJob
        String[] merged = prependArg(args, "--sql-dir", SQL_DIR);
        GenericSqlJob.main(merged);
    }

    private static String[] prependArg(String[] args, String key, String value) {
        String[] base = args == null ? new String[0] : args;
        String[] result = new String[base.length + 2];
        result[0] = key;
        result[1] = value;
        System.arraycopy(base, 0, result, 2, base.length);
        return result;
    }
}
