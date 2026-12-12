package com.sean.llm_gateway.admin;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.util.StringUtils;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import com.sean.llm_gateway.auth.ApiKeyEntity;
import com.sean.llm_gateway.auth.ApiKeyService;
import com.sean.llm_gateway.quota.Pricing;
import com.sean.llm_gateway.quota.UsageLogRepository;

/**
 * 管理虚拟 key 的接口，受 AdminTokenFilter 保护。金额对外一律用美元（BigDecimal），内部存微美元。
 *
 *   POST /admin/keys                  创建，返回明文 key（只返回这一次）
 *   GET  /admin/keys                  列表（不含明文和哈希）
 *   POST /admin/keys/{id}/disable     禁用，所有网关实例立即生效
 *   PUT  /admin/keys/{id}/limits      修改 RPM/TPM 上限（null 表示不限）
 *   POST /admin/keys/{id}/topup       充值
 *   GET  /admin/keys/{id}/usage       累计用量和最近的请求
 *   GET  /admin/keys/{id}/repeats     完全相同的请求占多少
 *   GET  /admin/keys/{id}/estimate-accuracy  token 估算误差（影子估算）
 *   PUT  /admin/keys/{id}/degradation  Redis 不可用时的限流策略
 */
@RestController
@RequestMapping("/admin/keys")
public class AdminKeyController {

    private final ApiKeyService apiKeyService;
    private final UsageLogRepository usageLogs;

    public AdminKeyController(ApiKeyService apiKeyService, UsageLogRepository usageLogs) {
        this.apiKeyService = apiKeyService;
        this.usageLogs = usageLogs;
    }

    /** @param balanceUsd 初始余额；不填表示这个 key 不计费 */
    public record CreateKeyRequest(String name, Integer expiresInDays, Integer rpmLimit, Integer tpmLimit,
                                   BigDecimal balanceUsd) {
    }

    public record LimitsRequest(Integer rpmLimit, Integer tpmLimit) {
    }

    public record TopUpRequest(BigDecimal amountUsd) {
    }

    public record KeyView(long id, String name, String prefix, String status, LocalDateTime createdAt,
                          LocalDateTime expiresAt, Integer rpmLimit, Integer tpmLimit, BigDecimal balanceUsd) {
        static KeyView from(ApiKeyEntity e) {
            return new KeyView(e.getId(), e.getName(), e.getKeyPrefix(), e.getStatus(), e.getCreatedAt(),
                    e.getExpiresAt(), e.getRpmLimit(), e.getTpmLimit(),
                    e.getBalanceMicros() == null ? null : Pricing.microsToUsd(e.getBalanceMicros()));
        }
    }

    @PostMapping
    public ResponseEntity<?> create(@RequestBody CreateKeyRequest request) {
        if (request == null || !StringUtils.hasText(request.name())) {
            return badRequest("'name' is required");
        }
        if (request.expiresInDays() != null && request.expiresInDays() <= 0) {
            return badRequest("'expiresInDays' must be positive");
        }
        if (isNegative(request.rpmLimit()) || isNegative(request.tpmLimit())) {
            return badRequest("limits must not be negative");
        }
        if (request.balanceUsd() != null && request.balanceUsd().signum() < 0) {
            return badRequest("'balanceUsd' must not be negative");
        }
        LocalDateTime expiresAt = request.expiresInDays() == null ? null
                : LocalDateTime.now().plusDays(request.expiresInDays());
        Long balance = request.balanceUsd() == null ? null : Pricing.usdToMicros(request.balanceUsd());
        return ResponseEntity.status(HttpStatus.CREATED).body(apiKeyService.create(new ApiKeyService.KeySpec(
                request.name().trim(), expiresAt, request.rpmLimit(), request.tpmLimit(), balance)));
    }

    @GetMapping
    public List<KeyView> list() {
        return apiKeyService.list().stream().map(KeyView::from).toList();
    }

    @PostMapping("/{id}/disable")
    public ResponseEntity<?> disable(@PathVariable long id) {
        return apiKeyService.disable(id) ? ResponseEntity.noContent().build() : notFound(id);
    }

    @PutMapping("/{id}/limits")
    public ResponseEntity<?> setLimits(@PathVariable long id, @RequestBody LimitsRequest request) {
        if (request == null || isNegative(request.rpmLimit()) || isNegative(request.tpmLimit())) {
            return badRequest("limits must not be negative");
        }
        return apiKeyService.setLimits(id, request.rpmLimit(), request.tpmLimit())
                ? ResponseEntity.noContent().build() : notFound(id);
    }

    @PostMapping("/{id}/topup")
    public ResponseEntity<?> topUp(@PathVariable long id, @RequestBody TopUpRequest request) {
        if (request == null || request.amountUsd() == null || request.amountUsd().signum() <= 0) {
            return badRequest("'amountUsd' must be positive");
        }
        if (!apiKeyService.topUp(id, Pricing.usdToMicros(request.amountUsd()))) {
            return notFound(id);
        }
        return ResponseEntity.ok(KeyView.from(apiKeyService.get(id).orElseThrow()));
    }

    @GetMapping("/{id}/usage")
    public ResponseEntity<?> usage(@PathVariable long id, @RequestParam(defaultValue = "20") int limit,
                                   @RequestParam(defaultValue = "5") int minutes) {
        if (apiKeyService.get(id).isEmpty()) {
            return notFound(id);
        }
        Map<String, Object> totals = usageLogs.totals(id);
        long costMicros = ((Number) totals.get("cost_micros")).longValue();
        return ResponseEntity.ok(Map.of(
                "requests", totals.get("requests"),
                "promptTokens", totals.get("prompt_tokens"),
                "completionTokens", totals.get("completion_tokens"),
                "costUsd", Pricing.microsToUsd(costMicros),
                // 被限流时先看这里：最近几分钟的额度被哪个来源用掉了
                "byClient", Map.of("minutes", Math.clamp(minutes, 1, 1440),
                        "clients", usageLogs.byClient(id, Math.clamp(minutes, 1, 1440))),
                "recent", usageLogs.recent(id, Math.clamp(limit, 1, 200))));
    }

    /**
     * 完全相同的请求占多少，按来源分。决定要不要做响应缓存之前先看这个：
     * 看 travel-web（真实用户）那一行，不看 travel-eval（评测反复跑同一组题，天然偏高）。
     */
    @GetMapping("/{id}/repeats")
    public ResponseEntity<?> repeats(@PathVariable long id, @RequestParam(defaultValue = "24") int hours,
                                     @RequestParam(defaultValue = "10") int windowMinutes) {
        if (apiKeyService.get(id).isEmpty()) {
            return notFound(id);
        }
        List<Map<String, Object>> rows = usageLogs.repeats(id, Math.clamp(hours, 1, 24 * 30),
                Math.clamp(windowMinutes, 1, 24 * 60));
        List<Map<String, Object>> clients = rows.stream().map(row -> {
            long requests = ((Number) row.get("requests")).longValue();
            long repeats = row.get("repeats") == null ? 0 : ((Number) row.get("repeats")).longValue();
            return Map.<String, Object>of("client", row.get("client"), "requests", requests, "repeats", repeats,
                    "repeatRate", requests == 0 ? 0.0 : Math.round(1000.0 * repeats / requests) / 1000.0);
        }).toList();
        return ResponseEntity.ok(Map.of("hours", hours, "windowMinutes", windowMinutes, "clients", clients));
    }

    public record DegradationRequest(String mode) {
    }

    /** Redis 不可用时这个 key 的限流策略；mode 为 null 恢复全局默认 */
    @PutMapping("/{id}/degradation")
    public ResponseEntity<?> degradation(@PathVariable long id, @RequestBody DegradationRequest request) {
        String mode = request.mode();
        if (mode != null) {
            try {
                com.sean.llm_gateway.config.GatewayProperties.Degradation.Mode.valueOf(mode);
            } catch (IllegalArgumentException e) {
                return badRequest("mode must be FAIL_OPEN, LOCAL_FALLBACK, FAIL_CLOSED or null");
            }
        }
        if (!apiKeyService.setDegradationMode(id, mode)) {
            return notFound(id);
        }
        return ResponseEntity.ok(Map.of("id", id, "degradationMode", mode == null ? "default" : mode));
    }

    /**
     * token 估算的误差（需要打开影子估算 gateway.quota.estimate-shadow-rate）。每行一个模型 × 来源 × 估算方式：
     * completionMape / chunkMape 是分词器估算和按 chunk 数估算的平均相对误差；
     * completionRatio = 真实 / 估算，乘到当前系数上就是建议的新系数。
     */
    @GetMapping("/{id}/estimate-accuracy")
    public ResponseEntity<?> estimateAccuracy(@PathVariable long id, @RequestParam(defaultValue = "24") int hours) {
        if (apiKeyService.get(id).isEmpty()) {
            return notFound(id);
        }
        List<Map<String, Object>> rows = usageLogs.estimateAccuracy(id, Math.clamp(hours, 1, 24 * 30)).stream()
                .map(row -> {
                    Map<String, Object> view = new java.util.LinkedHashMap<>(row);
                    view.put("completionRatio", ratio(row.get("completion_tokens"), row.get("est_completion_tokens")));
                    view.put("promptRatio", ratio(row.get("prompt_tokens"), row.get("est_prompt_tokens")));
                    for (String mape : List.of("completion_mape", "chunk_mape", "prompt_mape")) {
                        view.put(mape, round(row.get(mape)));
                    }
                    return (Map<String, Object>) view;
                }).toList();
        return ResponseEntity.ok(Map.of("hours", hours, "rows", rows));
    }

    private static Double ratio(Object actual, Object estimate) {
        if (!(actual instanceof Number a) || !(estimate instanceof Number e) || e.doubleValue() == 0) {
            return null;
        }
        return round(a.doubleValue() / e.doubleValue());
    }

    private static Double round(Object value) {
        return value instanceof Number n ? Math.round(n.doubleValue() * 1000) / 1000.0 : null;
    }

    private static boolean isNegative(Integer value) {
        return value != null && value < 0;
    }

    private static ResponseEntity<?> badRequest(String message) {
        return ResponseEntity.badRequest().body(error(message));
    }

    private static ResponseEntity<?> notFound(long id) {
        return ResponseEntity.status(HttpStatus.NOT_FOUND).body(error("API key " + id + " not found"));
    }

    private static Object error(String message) {
        return Map.of("error", Map.of("message", message, "type", "invalid_request_error"));
    }
}
