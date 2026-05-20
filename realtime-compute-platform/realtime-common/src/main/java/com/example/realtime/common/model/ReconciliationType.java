package com.example.realtime.common.model;

/**
 * 对账类型枚举。
 *
 * <p>用于区分 {@link ReconciliationResult#getReconType()} 字段的取值，
 * 避免散落字符串字面量。</p>
 */
public enum ReconciliationType {

    /** ODS 落库条数 vs 上游 Kafka 区间消息数。 */
    ODS_VS_UPSTREAM,

    /** ADS 关键指标 vs 在 ODS 端按相同口径再聚合的结果。 */
    ADS_VS_ODS
}
