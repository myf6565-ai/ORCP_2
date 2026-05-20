package com.example.realtime.admin.controller;

import com.example.realtime.admin.service.TopicConfigService;
import com.example.realtime.common.model.Result;
import com.example.realtime.common.model.TopicConfig;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

/**
 * topic 配置查询接口。
 */
@RestController
@RequestMapping("/api/admin/topics")
public class TopicConfigController {

    private final TopicConfigService topicConfigService;

    public TopicConfigController(TopicConfigService topicConfigService) {
        this.topicConfigService = topicConfigService;
    }

    /** 查询全部 topic 配置。 */
    @GetMapping
    public Result<List<TopicConfig>> list() {
        return Result.ok(topicConfigService.listAll());
    }
}
