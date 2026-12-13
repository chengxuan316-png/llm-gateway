package com.sean.llm_gateway.provider;

import java.math.BigDecimal;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;

import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

import com.sean.llm_gateway.config.GatewayProperties;
import com.sean.llm_gateway.quota.TokenEstimates;

/**
 * 按客户端请求里的 model 字段，找出所有能服务它的上游（RoutePlan）。
 *
 * 路由表有两个来源：
 *   - 配置文件（gateway.models）：启动时就校验，模型指向了不存在的厂商、厂商没写类型、权重全是 0，都直接启动失败（fail fast）；
 *   - 数据库（model_routes，通过管理接口改）：运行时增加、修改、下线模型，改权重、换上游，不用重启（见 RouteRefresher）。
 *     同名的以数据库为准；数据库里标记下线的，配置文件里有也不对外提供。
 *
 * 厂商（gateway.providers）只来自配置文件：地址和密钥属于部署配置，不放进数据库、也不能通过管理接口改。
 * 动态路由只能在已经配置好的厂商之间调整。
 *
 * 路由表是一个不可变的快照，整体替换（volatile 引用）：请求拿到的要么是旧表、要么是新表，不会看到改了一半的表。
 */
@Component
public class ModelRouter {

    private static final org.slf4j.Logger log = org.slf4j.LoggerFactory.getLogger(ModelRouter.class);

    /** 一份完整的路由表 */
    public record Snapshot(Map<String, RoutePlan> plans, Map<String, GatewayProperties.ModelRoute> models,
                           Map<String, String> sources, long version) {
    }

    private final Map<ProviderType, ProviderAdapter> adapters = new EnumMap<>(ProviderType.class);
    private final Map<String, GatewayProperties.Provider> providers;
    private final Map<String, GatewayProperties.ModelRoute> configured;
    private volatile Snapshot current;

    public ModelRouter(GatewayProperties properties, List<ProviderAdapter> adapterBeans) {
        adapterBeans.forEach(adapter -> adapters.put(adapter.type(), adapter));
        validateProviders(properties);
        warnAboutMissingKeys(properties);
        this.providers = properties.providers();
        this.configured = properties.models();
        this.current = build(Map.of(), Set.of(), 0); // 配置文件里的路由有错，这里就抛异常，启动失败
    }

    /**
     * 没配 key 的真实厂商：照样能启动（本地开发不一定每家都有 key），但要在日志里说清楚缺的是什么。
     * 否则请求会带着空 key 发出去，只能看到厂商回一句"需要 key"，看不出是哪个环境变量没设。
     */
    private static void warnAboutMissingKeys(GatewayProperties properties) {
        properties.providers().forEach((name, provider) -> {
            String url = provider.baseUrl() == null ? "" : provider.baseUrl();
            boolean local = url.contains("localhost") || url.contains("127.0.0.1");
            if (!local && !StringUtils.hasText(provider.apiKey())) {
                log.warn("provider '{}' ({}) has no API key: requests to it will be rejected upstream. "
                        + "Set its key (e.g. {}_API_KEY) in the gateway's environment", name, url,
                        name.toUpperCase().replace('-', '_'));
            }
        });
    }

    public Optional<RoutePlan> resolve(String model) {
        return Optional.ofNullable(current.plans().get(model));
    }

    /** 对外可用的模型列表，给 GET /v1/models 用。 */
    public Map<String, RoutePlan> plans() {
        return current.plans();
    }

    public Map<String, GatewayProperties.ModelRoute> models() {
        return current.models();
    }

    public Snapshot snapshot() {
        return current;
    }

    public Set<String> providerNames() {
        return providers.keySet();
    }

    /**
     * 用数据库里的路由覆盖配置文件，换上新的路由表。数据库里的某条路由有错（比如它指向的厂商后来从配置文件里删了），
     * 跳过这一条并打日志，别的照常生效：一条坏路由不能让整个路由表停在旧版本。
     *
     * @param overrides 数据库里的路由（模型名 → 配置）
     * @param disabled  数据库里标记下线的模型
     * @param version   这份路由表的版本，只往前走；比当前旧的直接忽略（并发的两次刷新，后到的可能是旧数据）
     * @return 是否换了
     */
    public synchronized boolean apply(Map<String, GatewayProperties.ModelRoute> overrides, Set<String> disabled,
                                      long version) {
        if (version <= current.version()) {
            return false;
        }
        current = build(overrides, disabled, version);
        log.info("routing table v{}: {} models", version, current.plans().size());
        return true;
    }

    /** 管理接口写入之前先校验：能不能建出一个可用的路由。不合法抛 IllegalArgumentException，说明原因 */
    public RoutePlan validate(String model, GatewayProperties.ModelRoute route) {
        try {
            return buildPlan(model, route);
        } catch (IllegalStateException e) {
            throw new IllegalArgumentException(e.getMessage(), e);
        }
    }

    private Snapshot build(Map<String, GatewayProperties.ModelRoute> overrides, Set<String> disabled, long version) {
        Map<String, GatewayProperties.ModelRoute> merged = new LinkedHashMap<>(configured);
        Map<String, String> sources = new TreeMap<>();
        configured.keySet().forEach(name -> sources.put(name, "config"));
        overrides.forEach((name, route) -> {
            merged.put(name, route);
            sources.put(name, "database");
        });
        disabled.forEach(name -> {
            merged.remove(name);
            sources.put(name, "disabled");
        });
        Map<String, RoutePlan> plans = new TreeMap<>();
        Map<String, GatewayProperties.ModelRoute> models = new TreeMap<>();
        merged.forEach((name, route) -> {
            if (overrides.containsKey(name)) {
                try {
                    plans.put(name, buildPlan(name, route));
                    models.put(name, route);
                } catch (IllegalStateException e) {
                    log.error("ignoring route for '{}' from the database: {}", name, e.getMessage());
                    sources.put(name, "invalid");
                }
            } else {
                plans.put(name, buildPlan(name, route)); // 配置文件的错误：启动时就失败
                models.put(name, route);
            }
        });
        return new Snapshot(Map.copyOf(plans), Map.copyOf(models), Map.copyOf(sources), version);
    }

    private RoutePlan buildPlan(String model, GatewayProperties.ModelRoute route) {
        List<GatewayProperties.Target> targets = route.targets() != null && !route.targets().isEmpty()
                ? route.targets()
                : List.of(new GatewayProperties.Target(route.provider(), route.upstreamModel(), 1));
        BigDecimal inputPrice = nonNegative(model, route.inputPrice());
        BigDecimal outputPrice = nonNegative(model, route.outputPrice());

        TokenCalibration calibration = TokenCalibration.of(route.tokenizer(), route.tokenCalibration(),
                route.tokenCalibrationCjk());
        TokenEstimates.requireTokenizer(model, calibration.tokenizer()); // 配错了启动就失败，不要等到估算时
        List<RoutePlan.WeightedRoute> weighted = targets.stream().map(target -> {
            if (target.provider() == null) {
                throw new IllegalStateException("gateway.models." + model + " has a target without a provider");
            }
            GatewayProperties.Provider provider = providers.get(target.provider());
            if (provider == null) {
                throw new IllegalStateException(
                        "gateway.models." + model + " points to unknown provider '" + target.provider() + "'");
            }
            if (target.weight() < 0) {
                throw new IllegalStateException("gateway.models." + model + " has a negative weight");
            }
            String upstreamModel = StringUtils.hasText(target.upstreamModel()) ? target.upstreamModel() : model;
            ResolvedRoute resolved = new ResolvedRoute(model, upstreamModel, target.provider(), provider,
                    adapters.get(provider.type()), inputPrice, outputPrice, route.requestDefaults(), route.dropFields(),
                    calibration);
            return new RoutePlan.WeightedRoute(resolved, target.weight());
        }).toList();

        if (weighted.stream().noneMatch(w -> w.weight() > 0)) {
            throw new IllegalStateException("gateway.models." + model + " needs at least one target with weight > 0");
        }
        return new RoutePlan(model, weighted, strategy(model, route.strategy()));
    }

    private static RoutePlan.Strategy strategy(String model, String value) {
        if (!StringUtils.hasText(value)) {
            return RoutePlan.Strategy.WEIGHTED;
        }
        try {
            return RoutePlan.Strategy.valueOf(value.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new IllegalStateException("gateway.models." + model + " has an unknown strategy '" + value
                    + "' (weighted or latency)");
        }
    }

    private static BigDecimal nonNegative(String model, BigDecimal price) {
        if (price != null && price.signum() < 0) {
            throw new IllegalStateException("gateway.models." + model + " has a negative price");
        }
        return price == null ? BigDecimal.ZERO : price;
    }

    private void validateProviders(GatewayProperties properties) {
        properties.providers().forEach((name, provider) -> {
            if (provider.type() == null || !StringUtils.hasText(provider.baseUrl())) {
                throw new IllegalStateException("gateway.providers." + name + " needs both type and base-url");
            }
            if (!adapters.containsKey(provider.type())) {
                throw new IllegalStateException("No adapter for provider type " + provider.type());
            }
        });
    }
}
