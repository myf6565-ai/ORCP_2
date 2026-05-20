package com.example.realtime.common.model;

import java.time.LocalDateTime;

/**
 * {@code realtime_topic_config} 表的实体。
 *
 * <p>由 admin / ingestion 服务共享，承载 topic 与目标 ODS 表的映射关系，
 * 同时提供启停开关。</p>
 */
public class TopicConfig {

    private Long id;

    /** Kafka topic 名称，如 {@code ods.order_info}。 */
    private String topicName;

    /** ODS 表名，如 {@code ods_order_info}。 */
    private String tableName;

    /** 业务主键列，如 {@code order_id}。 */
    private String pkColumn;

    /** 是否启用：1 启用，0 关闭。 */
    private Integer enabled;

    private LocalDateTime createTime;
    private LocalDateTime updateTime;

    public Long getId() {
        return id;
    }

    public void setId(Long id) {
        this.id = id;
    }

    public String getTopicName() {
        return topicName;
    }

    public void setTopicName(String topicName) {
        this.topicName = topicName;
    }

    public String getTableName() {
        return tableName;
    }

    public void setTableName(String tableName) {
        this.tableName = tableName;
    }

    public String getPkColumn() {
        return pkColumn;
    }

    public void setPkColumn(String pkColumn) {
        this.pkColumn = pkColumn;
    }

    public Integer getEnabled() {
        return enabled;
    }

    public void setEnabled(Integer enabled) {
        this.enabled = enabled;
    }

    public boolean isEnabled() {
        return enabled != null && enabled == 1;
    }

    public LocalDateTime getCreateTime() {
        return createTime;
    }

    public void setCreateTime(LocalDateTime createTime) {
        this.createTime = createTime;
    }

    public LocalDateTime getUpdateTime() {
        return updateTime;
    }

    public void setUpdateTime(LocalDateTime updateTime) {
        this.updateTime = updateTime;
    }
}
