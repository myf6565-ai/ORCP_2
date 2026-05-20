package com.example.realtime.admin;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * admin-service 启动类。
 *
 * <p>开启 {@link EnableScheduling} 以驱动 {@code ReconciliationWorker} 等定时任务。</p>
 */
@SpringBootApplication(scanBasePackages = "com.example.realtime")
@EnableScheduling
public class AdminApplication {

    public static void main(String[] args) {
        SpringApplication.run(AdminApplication.class, args);
    }
}
