package com.example.realtime.common.model;

/**
 * Kafka 消息元数据封装。
 *
 * <p>每条 ODS 记录在落库时都会带上这些字段，方便后续做问题排查、对账和重放。</p>
 */
public class KafkaMeta {

    /** Kafka topic 名称。 */
    private String topic;

    /** 分区号。 */
    private int partition;

    /** 消息 offset。 */
    private long offset;

    /** 消息时间戳（毫秒）。 */
    private Long timestamp;

    public KafkaMeta() {
    }

    public KafkaMeta(String topic, int partition, long offset, Long timestamp) {
        this.topic = topic;
        this.partition = partition;
        this.offset = offset;
        this.timestamp = timestamp;
    }

    public String getTopic() {
        return topic;
    }

    public void setTopic(String topic) {
        this.topic = topic;
    }

    public int getPartition() {
        return partition;
    }

    public void setPartition(int partition) {
        this.partition = partition;
    }

    public long getOffset() {
        return offset;
    }

    public void setOffset(long offset) {
        this.offset = offset;
    }

    public Long getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(Long timestamp) {
        this.timestamp = timestamp;
    }
}
