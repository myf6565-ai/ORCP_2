package com.example.realtime.common.model;

/**
 * CDC 消息中的 op 类型。
 *
 * <p>统一定义在 common 模块，避免在各 UpsertService 中散落 "c"/"u"/"d"/"r" 字面量。</p>
 */
public enum OpType {

    /** insert。 */
    CREATE("c"),
    /** update。 */
    UPDATE("u"),
    /** delete。 */
    DELETE("d"),
    /** snapshot / read。 */
    READ("r");

    private final String code;

    OpType(String code) {
        this.code = code;
    }

    public String code() {
        return code;
    }

    /**
     * 根据 op 字符串解析为枚举。允许大小写不一致；非法值返回 {@code null}，
     * 由调用方决定是抛异常还是走死信。
     */
    public static OpType fromCode(String op) {
        if (op == null || op.isEmpty()) {
            return null;
        }
        String lower = op.toLowerCase();
        for (OpType t : values()) {
            if (t.code.equals(lower)) {
                return t;
            }
        }
        return null;
    }

    /** 是否属于"写入/更新"类（包含 c / u / r）。 */
    public boolean isUpsert() {
        return this == CREATE || this == UPDATE || this == READ;
    }

    /** 是否为删除。 */
    public boolean isDelete() {
        return this == DELETE;
    }
}
