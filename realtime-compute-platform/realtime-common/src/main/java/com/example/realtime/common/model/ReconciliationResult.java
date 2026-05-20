package com.example.realtime.common.model;

import java.math.BigDecimal;
import java.time.LocalDateTime;

/**
 * {@code realtime_reconciliation_result} 表的实体。
 *
 * <p>对账动作产出的一条结果，由 {@link ReconciliationType} 区分对账类型。</p>
 */
public class ReconciliationResult {

    private Long id;
    /** {@link ReconciliationType#name()}，例如 {@code ODS_VS_UPSTREAM} / {@code ADS_VS_ODS}。 */
    private String reconType;
    /** 被对账的目标表名或场景名，例如 {@code ods_order_info}、{@code ads_order_city_minute}。 */
    private String targetName;
    /** 时间 / 分片标识，便于多个分片下的对账记录区分。 */
    private String bucketKey;
    /** 期望条数（上游 / ODS 重聚合）。 */
    private Long expectedCount;
    /** 实际条数（ODS / ADS）。 */
    private Long actualCount;
    /** 期望金额（仅 ADS 对账使用）。 */
    private BigDecimal expectedAmount;
    /** 实际金额。 */
    private BigDecimal actualAmount;
    /** 条数差（actual - expected）。 */
    private Long diffCount;
    /** 金额差。 */
    private BigDecimal diffAmount;
    /** 是否通过（在阈值内）。 */
    private Integer passed;
    private String errorMsg;
    private LocalDateTime createTime;

    public Long getId() {
        return id;
    }

    public void setId(Long id) {
        this.id = id;
    }

    public String getReconType() {
        return reconType;
    }

    public void setReconType(String reconType) {
        this.reconType = reconType;
    }

    public String getTargetName() {
        return targetName;
    }

    public void setTargetName(String targetName) {
        this.targetName = targetName;
    }

    public String getBucketKey() {
        return bucketKey;
    }

    public void setBucketKey(String bucketKey) {
        this.bucketKey = bucketKey;
    }

    public Long getExpectedCount() {
        return expectedCount;
    }

    public void setExpectedCount(Long expectedCount) {
        this.expectedCount = expectedCount;
    }

    public Long getActualCount() {
        return actualCount;
    }

    public void setActualCount(Long actualCount) {
        this.actualCount = actualCount;
    }

    public BigDecimal getExpectedAmount() {
        return expectedAmount;
    }

    public void setExpectedAmount(BigDecimal expectedAmount) {
        this.expectedAmount = expectedAmount;
    }

    public BigDecimal getActualAmount() {
        return actualAmount;
    }

    public void setActualAmount(BigDecimal actualAmount) {
        this.actualAmount = actualAmount;
    }

    public Long getDiffCount() {
        return diffCount;
    }

    public void setDiffCount(Long diffCount) {
        this.diffCount = diffCount;
    }

    public BigDecimal getDiffAmount() {
        return diffAmount;
    }

    public void setDiffAmount(BigDecimal diffAmount) {
        this.diffAmount = diffAmount;
    }

    public Integer getPassed() {
        return passed;
    }

    public void setPassed(Integer passed) {
        this.passed = passed;
    }

    public String getErrorMsg() {
        return errorMsg;
    }

    public void setErrorMsg(String errorMsg) {
        this.errorMsg = errorMsg;
    }

    public LocalDateTime getCreateTime() {
        return createTime;
    }

    public void setCreateTime(LocalDateTime createTime) {
        this.createTime = createTime;
    }
}
