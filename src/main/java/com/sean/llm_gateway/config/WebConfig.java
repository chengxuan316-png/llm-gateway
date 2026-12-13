package com.sean.llm_gateway.config;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.listener.ChannelTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;

import io.micrometer.observation.ObservationRegistry;

import com.sean.llm_gateway.admin.AdminTokenFilter;
import com.sean.llm_gateway.api.ErrorResponses;
import com.sean.llm_gateway.auth.ApiKeyAuthFilter;
import com.sean.llm_gateway.auth.ApiKeyCache;
import com.sean.llm_gateway.auth.ApiKeyService;

/**
 * 注册过滤器和 Redis 订阅。
 *
 * 过滤器不加 @Component，而是在这里用 FilterRegistrationBean 注册：
 * 这样能精确控制它只拦截哪些路径（/v1/* 或 /admin/*），健康检查等接口不受影响。
 */
@Configuration(proxyBeanMethods = false)
public class WebConfig {

    @Bean
    FilterRegistrationBean<ApiKeyAuthFilter> apiKeyAuthFilter(ApiKeyService apiKeyService, ErrorResponses errors,
                                                              ObjectProvider<ObservationRegistry> observations) {
        FilterRegistrationBean<ApiKeyAuthFilter> registration = new FilterRegistrationBean<>(new ApiKeyAuthFilter(
                apiKeyService, errors, observations.getIfAvailable(() -> ObservationRegistry.NOOP)));
        registration.addUrlPatterns("/v1/*");
        return registration;
    }

    @Bean
    FilterRegistrationBean<AdminTokenFilter> adminTokenFilter(GatewayProperties properties, ErrorResponses errors) {
        FilterRegistrationBean<AdminTokenFilter> registration =
                new FilterRegistrationBean<>(new AdminTokenFilter(properties.adminToken(), errors));
        registration.addUrlPatterns("/admin/*");
        return registration;
    }

    /**
     * 订阅 key 失效通知：任何一个网关实例禁用了 key，都会通过 Redis 发布订阅通知所有实例清掉本地缓存。
     * Redis 暂时连不上时，容器会在后台自动重试订阅，不影响应用启动。
     */
    @Bean
    RedisMessageListenerContainer keyInvalidationListener(RedisConnectionFactory connectionFactory,
                                                          ApiKeyCache cache,
                                                          com.sean.llm_gateway.provider.RouteRefresher routes) {
        RedisMessageListenerContainer container = new RedisMessageListenerContainer();
        container.setConnectionFactory(connectionFactory);
        container.addMessageListener(
                (message, pattern) -> cache.evictLocal(new String(message.getBody())),
                new ChannelTopic(ApiKeyCache.INVALIDATE_CHANNEL));
        // 路由表变更通知：别的实例通过管理接口改了路由
        container.addMessageListener((message, pattern) -> routes.onNotice(new String(message.getBody())),
                new ChannelTopic(com.sean.llm_gateway.provider.RouteRefresher.CHANNEL));
        return container;
    }
}
