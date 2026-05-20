package com.example.realtime.admin.service;

import com.example.realtime.admin.mapper.TopicConfigMapper;
import com.example.realtime.common.model.TopicConfig;
import org.springframework.stereotype.Service;

import java.util.List;

/**
 * topic 配置查询服务。
 */
@Service
public class TopicConfigService {

    private final TopicConfigMapper topicConfigMapper;

    public TopicConfigService(TopicConfigMapper topicConfigMapper) {
        this.topicConfigMapper = topicConfigMapper;
    }

    /** 查询全部 topic 配置。 */
    public List<TopicConfig> listAll() {
        return topicConfigMapper.findAll();
    }
}
