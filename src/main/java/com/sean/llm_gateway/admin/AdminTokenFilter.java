package com.sean.llm_gateway.admin;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;

import org.springframework.util.StringUtils;
import org.springframework.web.filter.OncePerRequestFilter;

import com.sean.llm_gateway.api.ErrorResponses;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;

/**
 * 管理接口（/admin/*）的口令校验：请求头 X-Admin-Token 必须等于配置的 gateway.admin-token。
 * 没配置口令时管理接口整体关闭，避免"忘了设密码"导致谁都能创建 key。
 */
public class AdminTokenFilter extends OncePerRequestFilter {

    private final byte[] expected;
    private final ErrorResponses errors;

    public AdminTokenFilter(String adminToken, ErrorResponses errors) {
        this.expected = StringUtils.hasText(adminToken) ? adminToken.getBytes(StandardCharsets.UTF_8) : null;
        this.errors = errors;
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        if (expected == null) {
            errors.write(response, 403, "permission_error",
                    "Admin API is disabled. Set GATEWAY_ADMIN_TOKEN to enable it.", null);
            return;
        }
        String provided = request.getHeader("X-Admin-Token");
        // MessageDigest.isEqual 是常量时间比较：用 equals 的话，比较耗时会随匹配的前缀长度变化，
        // 攻击者可以通过测量响应时间逐位猜出口令（时序攻击）
        if (provided == null || !MessageDigest.isEqual(expected, provided.getBytes(StandardCharsets.UTF_8))) {
            errors.write(response, 401, "invalid_request_error", "Invalid admin token", null);
            return;
        }
        chain.doFilter(request, response);
    }
}
