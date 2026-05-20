package com.example.realtime.ingestion.mapper;

import com.example.realtime.common.model.TopicConfig;
import org.apache.ibatis.annotations.Mapper;

import java.util.List;

/**
 * {@code realtime_topic_config} 的 MyBatis Mapper（ingestion 服务端）。
 *
 * <p>仅暴露 ingestion 需要的查询方法。SQL 与 admin 服务的 Mapper 共用同一张表，
 * 各自维护独立的 namespace 以避免跨模块依赖。</p>
 */
@Mapper
public interface TopicConfigMapper {

    List<TopicConfig> findAll();

    List<TopicConfig> findEnabled();
}
