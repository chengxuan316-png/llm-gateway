package com.sean.llm_gateway.admin;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.util.StringUtils;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import com.sean.llm_gateway.config.GatewayProperties;
import com.sean.llm_gateway.provider.ModelRouter;
import com.sean.llm_gateway.provider.RoutePlan;
import com.sean.llm_gateway.provider.RouteRefresher;
import com.sean.llm_gateway.provider.RouteStore;
import com.sean.llm_gateway.provider.UpstreamLatency;
import com.sean.llm_gateway.resilience.UpstreamHealth;

/**
 * 动态模型路由的管理接口（受 AdminTokenFilter 保护）。改完立即在本实例生效，并通知其他实例（见 RouteRefresher）。
 *
 *   GET    /admin/models                     当前路由表：每个模型的来源、策略、上游、权重、延迟、熔断状态
 *   GET    /admin/models/{name}/history      修改历史（谁、什么时候、改成了什么）
 *   PUT    /admin/models/{name}              新增或整体替换一个模型的路由（写入前先校验，不合法 400，不会写进去）
 *   PUT    /admin/models/{name}/weights      只改权重：{"openai": 3, "deepseek": 1}，按 provider 名匹配
 *   POST   /admin/models/{name}/disable      下线（配置文件里有也不再提供）
 *   DELETE /admin/models/{name}              删掉数据库里的这条，回到配置文件的版本（没有就不再提供）
 *   POST   /admin/models/{name}/rollback     回滚到某个版本：{"version": 12}
 *
 * 请求头 X-Admin-User 记进修改历史（可选）。
 */
@RestController
@RequestMapping("/admin/models")
public class AdminModelController {

    /** 写入用的格式：和配置文件里 gateway.models.<name> 一样，target 的 weight 不填当 1 */
    public record RouteSpec(String provider, String upstreamModel, List<TargetSpec> targets, BigDecimal inputPrice,
                            BigDecimal outputPrice, Map<String, String> requestDefaults, List<String> dropFields,
                            String tokenizer, Double tokenCalibration, Double tokenCalibrationCjk, String strategy) {

        GatewayProperties.ModelRoute toRoute() {
            List<GatewayProperties.Target> converted = targets == null ? null : targets.stream()
                    .map(t -> new GatewayProperties.Target(t.provider(), t.upstreamModel(),
                            t.weight() == null ? 1 : t.weight()))
                    .toList();
            return new GatewayProperties.ModelRoute(provider, upstreamModel, converted, inputPrice, outputPrice,
                    requestDefaults, dropFields, tokenizer, tokenCalibration, tokenCalibrationCjk, strategy);
        }
    }

    public record TargetSpec(String provider, String upstreamModel, Integer weight) {
    }

    public record RollbackRequest(Long version) {
    }

    private final ModelRouter router;
    private final RouteStore store;
    private final RouteRefresher refresher;
    private final UpstreamLatency latency;
    private final UpstreamHealth health;

    public AdminModelController(ModelRouter router, RouteStore store, RouteRefresher refresher,
                                UpstreamLatency latency, UpstreamHealth health) {
        this.router = router;
        this.store = store;
        this.refresher = refresher;
        this.latency = latency;
        this.health = health;
    }

    @GetMapping
    public Map<String, Object> list() {
        ModelRouter.Snapshot snapshot = router.snapshot();
        Map<String, String> circuits = new LinkedHashMap<>();
        health.statuses().forEach(s -> circuits.put(s.provider(), s.state()));
        Map<String, Double> latencies = latency.snapshot();
        List<Map<String, Object>> models = new ArrayList<>();
        new java.util.TreeMap<>(snapshot.plans()).forEach((name, plan) -> {
            GatewayProperties.ModelRoute route = snapshot.models().get(name);
            List<Map<String, Object>> targets = plan.targets().stream().map(t -> {
                Map<String, Object> view = new LinkedHashMap<>();
                view.put("provider", t.route().providerName());
                view.put("upstreamModel", t.route().upstreamModel());
                view.put("weight", t.weight());
                view.put("latencyMs", latencies.get(t.route().providerName() + "/" + t.route().upstreamModel()));
                view.put("circuit", circuits.getOrDefault(t.route().providerName(), "CLOSED"));
                return view;
            }).toList();
            Map<String, Object> view = new LinkedHashMap<>();
            view.put("name", name);
            view.put("source", snapshot.sources().get(name));
            view.put("strategy", plan.strategy().name().toLowerCase());
            view.put("inputPrice", route.inputPrice());
            view.put("outputPrice", route.outputPrice());
            view.put("targets", targets);
            models.add(view);
        });
        List<String> unavailable = snapshot.sources().entrySet().stream()
                .filter(e -> e.getValue().equals("disabled") || e.getValue().equals("invalid"))
                .map(e -> e.getKey() + " (" + e.getValue() + ")").toList();
        return Map.of("version", snapshot.version(), "models", models, "unavailable", unavailable,
                "providers", router.providerNames().stream().sorted().toList());
    }

    @GetMapping("/{name}/history")
    public List<RouteStore.History> history(@PathVariable String name) {
        return store.history(name);
    }

    @PutMapping("/{name}")
    public ResponseEntity<?> put(@PathVariable String name, @RequestBody RouteSpec spec,
                                 @RequestHeader(value = "X-Admin-User", required = false) String user) {
        if (!validName(name)) {
            return badRequest("model names may contain letters, digits, '.', '-' and '_' (at most 128)");
        }
        if (spec == null) {
            return badRequest("a route is required");
        }
        GatewayProperties.ModelRoute route = spec.toRoute();
        try {
            router.validate(name, route);
        } catch (IllegalArgumentException e) {
            return badRequest(e.getMessage());
        }
        return changed(store.put(name, route, user));
    }

    @PutMapping("/{name}/weights")
    public ResponseEntity<?> weights(@PathVariable String name, @RequestBody Map<String, Integer> weights,
                                     @RequestHeader(value = "X-Admin-User", required = false) String user) {
        RoutePlan plan = router.plans().get(name);
        GatewayProperties.ModelRoute current = router.models().get(name);
        if (plan == null || current == null) {
            return notFound(name);
        }
        for (String provider : weights.keySet()) {
            if (plan.targets().stream().noneMatch(t -> t.route().providerName().equals(provider))) {
                return badRequest("'" + name + "' has no target on provider '" + provider + "'");
            }
        }
        // 从当前生效的路由出发（可能来自配置文件），只换权重；简写形式展开成 targets
        List<GatewayProperties.Target> targets = plan.targets().stream()
                .map(t -> new GatewayProperties.Target(t.route().providerName(), t.route().upstreamModel(),
                        weights.getOrDefault(t.route().providerName(), t.weight())))
                .toList();
        GatewayProperties.ModelRoute route = new GatewayProperties.ModelRoute(null, null, targets,
                current.inputPrice(), current.outputPrice(), current.requestDefaults(), current.dropFields(),
                current.tokenizer(), current.tokenCalibration(), current.tokenCalibrationCjk(), current.strategy());
        try {
            router.validate(name, route);
        } catch (IllegalArgumentException e) {
            return badRequest(e.getMessage());
        }
        return changed(store.put(name, route, user));
    }

    @PostMapping("/{name}/disable")
    public ResponseEntity<?> disable(@PathVariable String name,
                                     @RequestHeader(value = "X-Admin-User", required = false) String user) {
        if (!router.plans().containsKey(name)) {
            return notFound(name);
        }
        return changed(store.disable(name, user));
    }

    @DeleteMapping("/{name}")
    public ResponseEntity<?> delete(@PathVariable String name,
                                    @RequestHeader(value = "X-Admin-User", required = false) String user) {
        String source = router.snapshot().sources().get(name);
        if (source == null || source.equals("config")) {
            return badRequest("'" + name + "' has no database route to delete");
        }
        return changed(store.delete(name, user));
    }

    @PostMapping("/{name}/rollback")
    public ResponseEntity<?> rollback(@PathVariable String name, @RequestBody RollbackRequest request,
                                      @RequestHeader(value = "X-Admin-User", required = false) String user) {
        if (request == null || request.version() == null) {
            return badRequest("'version' is required");
        }
        try {
            return changed(store.rollback(name, request.version(), user));
        } catch (IllegalArgumentException e) {
            return badRequest(e.getMessage());
        }
    }

    private ResponseEntity<?> changed(long version) {
        refresher.changed(version);
        return ResponseEntity.ok(Map.of("version", version, "serving", router.snapshot().version()));
    }

    private static boolean validName(String name) {
        return StringUtils.hasText(name) && name.length() <= 128 && name.matches("[A-Za-z0-9._-]+");
    }

    private static ResponseEntity<?> badRequest(String message) {
        return ResponseEntity.badRequest().body(Map.of("error",
                Map.of("message", message, "type", "invalid_request_error")));
    }

    private static ResponseEntity<?> notFound(String name) {
        return ResponseEntity.status(HttpStatus.NOT_FOUND).body(Map.of("error",
                Map.of("message", "No model '" + name + "'", "type", "invalid_request_error")));
    }
}
