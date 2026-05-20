package com.example.realtime.flink.udf;

import org.apache.flink.table.functions.ScalarFunction;

import java.math.BigDecimal;

/**
 * 防御式的 BigDecimal 转换 UDF。
 *
 * <p>对 {@code null} 或无法解析的输入返回 {@code BigDecimal.ZERO}，
 * 比让聚合算子因脏数据崩溃要安全得多。</p>
 *
 * <p>注册方式：</p>
 * <pre>
 *   tableEnv.createTemporarySystemFunction("safe_decimal", SafeDecimalUdf.class);
 * </pre>
 */
public class SafeDecimalUdf extends ScalarFunction {

    /**
     * 将任意输入转换为 BigDecimal；不可解析时返回 0。
     */
    public BigDecimal eval(Object input) {
        if (input == null) {
            return BigDecimal.ZERO;
        }
        if (input instanceof BigDecimal) {
            return (BigDecimal) input;
        }
        if (input instanceof Number) {
            return BigDecimal.valueOf(((Number) input).doubleValue());
        }
        try {
            return new BigDecimal(input.toString());
        } catch (Exception ex) {
            return BigDecimal.ZERO;
        }
    }
}
