package com.example.realtime.common.model;

import java.util.Map;

/**
 * 上游 Kafka topic 统一使用的标准 CDC 消息封装。
 *
 * @param <T> after / before 数据载荷类型，通常为 {@code Map<String, Object>}。
 */
public class CdcMessage<T> {

    /** 表名，例如 order_info。 */
    private String table;

    /** 操作类型：c=insert, u=update, d=delete, r=snapshot。 */
    private String op;

    /** 事件发生时间，毫秒时间戳。 */
    private Long tsMs;

    /** 主键字段及其值。 */
    private Map<String, Object> pk;

    /** 变更前数据。 */
    private T before;

    /** 变更后数据。 */
    private T after;

    public String getTable() {
        return table;
    }

    public void setTable(String table) {
        this.table = table;
    }

    public String getOp() {
        return op;
    }

    public void setOp(String op) {
        this.op = op;
    }

    public Long getTsMs() {
        return tsMs;
    }

    public void setTsMs(Long tsMs) {
        this.tsMs = tsMs;
    }

    public Map<String, Object> getPk() {
        return pk;
    }

    public void setPk(Map<String, Object> pk) {
        this.pk = pk;
    }

    public T getBefore() {
        return before;
    }

    public void setBefore(T before) {
        this.before = before;
    }

    public T getAfter() {
        return after;
    }

    public void setAfter(T after) {
        this.after = after;
    }
}
