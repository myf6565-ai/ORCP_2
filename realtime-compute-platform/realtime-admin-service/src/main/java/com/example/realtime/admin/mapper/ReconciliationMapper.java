package com.example.realtime.admin.mapper;

import com.example.realtime.common.model.ReconciliationResult;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

import java.util.List;
import java.util.Map;

/**
 * 对账相关的 MyBatis Mapper。
 *
 * <p>覆盖三类 SQL：</p>
 * <ul>
 *   <li>对账原始数据查询：从 ODS / ADS 各自聚合；</li>
 *   <li>对账结果落库：写入 {@code realtime_reconciliation_result}；</li>
 *   <li>对账结果回查：管理 UI 展示历史记录。</li>
 * </ul>
 */
@Mapper
public interface ReconciliationMapper {

    // ----------- ODS vs 上游 ----------- //

    /**
     * 查询某张 ODS 表在指定时间窗口内、按 (kafka_topic, kafka_partition) 分组的
     * 落库统计：min_offset / max_offset / count。
     *
     * @param table 表名（注意：拼接到 SQL 中，调用方需保证白名单）
     */
    List<Map<String, Object>> aggregateOdsOffsets(@Param("table") String table,
                                                  @Param("startTime") String startTime,
                                                  @Param("endTime") String endTime);

    // ----------- ADS vs ODS ----------- //

    /**
     * ADS 端按 (stat_minute, city) 维度的分钟级订单结果聚合（直接读 ADS 表）。
     */
    List<Map<String, Object>> aggregateAdsOrderCityMinute(@Param("startTime") String startTime,
                                                          @Param("endTime") String endTime);

    /**
     * 在 ODS 端按相同口径重新聚合：分钟级、按城市，仅统计已支付订单。
     */
    List<Map<String, Object>> reaggregateOdsOrderCityMinute(@Param("startTime") String startTime,
                                                            @Param("endTime") String endTime);

    /**
     * 多 ODS 关联场景的 ADS 端聚合（直接读 {@code ads_vip_pay_city_minute}）。
     */
    List<Map<String, Object>> aggregateAdsVipPayCityMinute(@Param("startTime") String startTime,
                                                           @Param("endTime") String endTime);

    /**
     * 多 ODS 关联场景的 ODS 端重聚合：
     * 用 {@code ods_order_info} 关联 {@code ods_user_info} / {@code ods_goods_info}，
     * 按 (stat_minute, city, category) 分组重算 VIP 用户支付指标。
     */
    List<Map<String, Object>> reaggregateOdsVipPayCityMinute(@Param("startTime") String startTime,
                                                             @Param("endTime") String endTime);

    // ----------- 结果落库与查询 ----------- //

    int insertResult(ReconciliationResult row);

    int batchInsertResults(@Param("rows") List<ReconciliationResult> rows);

    /** 按类型 / 目标表 / 时间倒序查询对账结果，最多 limit 条。 */
    List<ReconciliationResult> findRecent(@Param("reconType") String reconType,
                                          @Param("targetName") String targetName,
                                          @Param("limit") int limit);
}
