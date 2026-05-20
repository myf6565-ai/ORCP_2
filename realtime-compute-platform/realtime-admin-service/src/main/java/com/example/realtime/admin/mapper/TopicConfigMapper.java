package com.example.realtime.admin.mapper;

import com.example.realtime.common.model.TopicConfig;
import org.apache.ibatis.annotations.Mapper;

import java.util.List;

/**
 * {@code realtime_topic_config} 的 MyBatis Mapper。
 *
 * <p>SQL 写在 {@code resources/mapper/TopicConfigMapper.xml}，便于扩展复杂查询。</p>
 */
@Mapper
public interface TopicConfigMapper {

    List<TopicConfig> findAll();

    List<TopicConfig> findEnabled();

    TopicConfig findByTopicName(String topicName);
}
