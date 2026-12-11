package com.sean.llm_gateway.auth;

import java.io.IOException;
import java.util.Optional;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.web.filter.OncePerRequestFilter;

import com.sean.llm_gateway.api.ErrorResponses;

import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;

/**
 * 对所有 /v1/* 请求校验虚拟 key：Authorization: Bearer sk-gw-...
 *
 * 放在 Filter 里而不是 Controller 里：鉴权是横切关注点，所有接口都要做，
 * 而且不通过的请求在进入 Spring MVC 之前就被挡掉，后续的限流、计费也能直接拿到 key 信息。
 */
public class ApiKeyAuthFilter extends OncePerRequestFilter {

    /** 鉴权通过后，key 信息放在 request 的这个属性里，后面的代码按这个名字取。 */
    public static final String ATTRIBUTE = "gateway.apiKey";

    private static final Logger log = LoggerFactory.getLogger(ApiKeyAuthFilter.class);

    private final ApiKeyService apiKeyService;
    private final ErrorResponses errors;
    private final ObservationRegistry observations;

    public ApiKeyAuthFilter(ApiKeyService apiKeyService, ErrorResponses errors) {
        this(apiKeyService, errors, ObservationRegistry.NOOP);
    }

    public ApiKeyAuthFilter(ApiKeyService apiKeyService, ErrorResponses errors, ObservationRegistry observations) {
        this.apiKeyService = apiKeyService;
        this.errors = errors;
        this.observations = observations;
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        String header = request.getHeader("Authorization");
        if (header == null || !header.regionMatches(true, 0, "Bearer ", 0, 7) || header.length() <= 7) {
            errors.write(response, 401, "invalid_request_error",
                    "Missing API key. Send it as 'Authorization: Bearer <key>'.", "invalid_api_key");
            return;
        }
        String rawKey = header.substring(7).trim();

        Optional<ApiKeyInfo> key;
        // 调用链里单独一段：缓存没命中时要查 Redis 甚至 MySQL，慢了能看出来
        Observation lookup = Observation.start("gateway.auth", observations);
        try (Observation.Scope ignored = lookup.openScope()) {
            key = apiKeyService.authenticate(rawKey);
            lookup.highCardinalityKeyValue("found", String.valueOf(key.isPresent()));
        } catch (ApiKeyCache.KeyLookupException e) {
            // Redis 和 MySQL 都查不了：不能放行（不能"失败就默认通过"），返回 503 让客户端稍后重试
            log.error("api key lookup failed", e.getCause());
            lookup.error(e);
            errors.write(response, 503, "service_unavailable", "Authentication is temporarily unavailable", null);
            return;
        } finally {
            lookup.stop();
        }
        if (key.isEmpty()) {
            // 不区分"不存在""已禁用""已过期"：告诉攻击者具体原因等于帮他试探
            errors.write(response, 401, "invalid_request_error",
                    "Incorrect API key provided: " + ApiKeys.displayPrefix(rawKey) + "...", "invalid_api_key");
            return;
        }
        request.setAttribute(ATTRIBUTE, key.get());
        chain.doFilter(request, response);
    }
}
