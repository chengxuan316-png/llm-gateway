package com.sean.llm_gateway;

import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.mysql.MySQLContainer;

/**
 * 测试用的 MySQL 和 Redis，由 Testcontainers 在 Docker 里启动。
 *
 * @ServiceConnection 让 Spring Boot 自动把数据源、Redis 的地址指向这些容器，不用手写配置。
 * 容器是静态单例：所有测试类共用一套，整个测试过程只启动一次，速度快很多。
 */
@TestConfiguration(proxyBeanMethods = false)
public class TestcontainersConfiguration {

    static final MySQLContainer MYSQL = new MySQLContainer("mysql:8.4");

    @SuppressWarnings("resource")
    static final GenericContainer<?> REDIS = new GenericContainer<>("redis:7.4-alpine").withExposedPorts(6379);

    @Bean
    @ServiceConnection
    MySQLContainer mysqlContainer() {
        return MYSQL;
    }

    @Bean
    @ServiceConnection(name = "redis")
    GenericContainer<?> redisContainer() {
        return REDIS;
    }
}
