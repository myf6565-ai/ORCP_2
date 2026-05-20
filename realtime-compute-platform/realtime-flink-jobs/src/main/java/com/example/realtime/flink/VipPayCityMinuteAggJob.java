package com.example.realtime.flink;

/**
 * 多 ODS 关联聚合作业：订单 × 用户 × 商品 → 按城市与类目的分钟级 VIP 支付指标。
 *
 * <p>逻辑全部表达为 SQL，存放于 {@code resources/sql/vip_pay_city_minute/}。
 * 本类只是 {@link GenericSqlJob} 的薄包装，保留独立主类名以便：</p>
 * <ul>
 *   <li>{@code realtime_job_config} 种子数据无需修改 main class；</li>
 *   <li>历史的提交脚本可继续直接运行；</li>
 *   <li>Flink Web UI 上的作业名清晰可读，便于多场景并行时区分。</li>
 * </ul>
 */
public class VipPayCityMinuteAggJob {

    /** 作业 SQL 目录。 */
    public static final String SQL_DIR = "sql/vip_pay_city_minute";

    public static void main(String[] args) throws Exception {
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
