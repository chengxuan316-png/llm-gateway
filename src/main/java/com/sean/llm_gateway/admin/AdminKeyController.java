package com.sean.llm_gateway.admin;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.util.StringUtils;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import com.sean.llm_gateway.auth.ApiKeyEntity;
import com.sean.llm_gateway.auth.ApiKeyService;

/**
 * 管理虚拟 key 的接口，受 AdminTokenFilter 保护。
 *
 *   POST /admin/keys                 创建，返回明文 key（只返回这一次）
 *   GET  /admin/keys                 列表（不含明文和哈希）
 *   POST /admin/keys/{id}/disable    禁用，所有网关实例立即生效
 */
@RestController
@RequestMapping("/admin/keys")
public class AdminKeyController {

    private final ApiKeyService apiKeyService;

    public AdminKeyController(ApiKeyService apiKeyService) {
        this.apiKeyService = apiKeyService;
    }

    public record CreateKeyRequest(String name, Integer expiresInDays) {
    }

    public record KeyView(long id, String name, String prefix, String status,
                          LocalDateTime createdAt, LocalDateTime expiresAt) {
        static KeyView from(ApiKeyEntity entity) {
            return new KeyView(entity.getId(), entity.getName(), entity.getKeyPrefix(), entity.getStatus(),
                    entity.getCreatedAt(), entity.getExpiresAt());
        }
    }

    @PostMapping
    public ResponseEntity<?> create(@RequestBody CreateKeyRequest request) {
        if (request == null || !StringUtils.hasText(request.name())) {
            return ResponseEntity.badRequest().body(error("'name' is required"));
        }
        if (request.expiresInDays() != null && request.expiresInDays() <= 0) {
            return ResponseEntity.badRequest().body(error("'expiresInDays' must be positive"));
        }
        LocalDateTime expiresAt = request.expiresInDays() == null ? null
                : LocalDateTime.now().plusDays(request.expiresInDays());
        return ResponseEntity.status(HttpStatus.CREATED)
                .body(apiKeyService.create(request.name().trim(), expiresAt));
    }

    @GetMapping
    public List<KeyView> list() {
        return apiKeyService.list().stream().map(KeyView::from).toList();
    }

    @PostMapping("/{id}/disable")
    public ResponseEntity<?> disable(@PathVariable long id) {
        return apiKeyService.disable(id)
                ? ResponseEntity.noContent().build()
                : ResponseEntity.status(HttpStatus.NOT_FOUND).body(error("API key " + id + " not found"));
    }

    private static Object error(String message) {
        return Map.of("error", Map.of("message", message, "type", "invalid_request_error"));
    }
}
