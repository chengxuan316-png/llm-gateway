package com.sean.llm_gateway.provider;

import java.math.BigDecimal;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

import com.sean.llm_gateway.config.GatewayProperties;

/**
 * 按客户端请求里的 model 字段，找出所有能服务它的上游（RoutePlan）。
 *
 * 启动时就校验配置：模型指向了不存在的厂商、厂商没写类型、权重全是 0，都直接启动失败，
 * 而不是等到线上第一个请求进来才报错（fail fast）。
 */
@Component
public class ModelRouter {

    private final Map<ProviderType, ProviderAdapter> adapters = new EnumMap<>(ProviderType.class);
    private final Map<String, GatewayProperties.ModelRoute> models;
    private final Map<String, RoutePlan> plans;

    public ModelRouter(GatewayProperties properties, List<ProviderAdapter> adapterBeans) {
        adapterBeans.forEach(adapter -> adapters.put(adapter.type(), adapter));
        validateProviders(properties);
        this.models = properties.models();
        // 路由表启动时算好，之后只读：每个请求查一次 Map，不用重复拼装
        this.plans = properties.models().entrySet().stream().collect(Collectors.toUnmodifiableMap(
                Map.Entry::getKey, e -> buildPlan(e.getKey(), e.getValue(), properties.providers())));
    }

    public Optional<RoutePlan> resolve(String model) {
        return Optional.ofNullable(plans.get(model));
    }

    /** 对外可用的模型列表，给 GET /v1/models 用。 */
    public Map<String, RoutePlan> plans() {
        return plans;
    }

    public Map<String, GatewayProperties.ModelRoute> models() {
        return models;
    }

    private RoutePlan buildPlan(String model, GatewayProperties.ModelRoute route,
                                Map<String, GatewayProperties.Provider> providers) {
        List<GatewayProperties.Target> targets = route.targets() != null && !route.targets().isEmpty()
                ? route.targets()
                : List.of(new GatewayProperties.Target(route.provider(), route.upstreamModel(), 1));
        BigDecimal inputPrice = nonNegative(model, route.inputPrice());
        BigDecimal outputPrice = nonNegative(model, route.outputPrice());

        List<RoutePlan.WeightedRoute> weighted = targets.stream().map(target -> {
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
                    adapters.get(provider.type()), inputPrice, outputPrice, route.requestDefaults());
            return new RoutePlan.WeightedRoute(resolved, target.weight());
        }).toList();

        if (weighted.stream().noneMatch(w -> w.weight() > 0)) {
            throw new IllegalStateException("gateway.models." + model + " needs at least one target with weight > 0");
        }
        return new RoutePlan(model, weighted);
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
