package com.example.realtime.ingestion.config;

import org.springframework.context.annotation.Configuration;

/**
 * DataSource 配置占位类。
 *
 * <p>HikariCP / DataSource Bean 由 Spring Boot 通过 {@code spring.datasource.*}
 * 自动装配，本类仅按实施文档要求保留 config 包结构。如需多数据源、读写分离等
 * 能力，再在此处扩展即可。</p>
 */
@Configuration
public class DataSourceConfig {
}
