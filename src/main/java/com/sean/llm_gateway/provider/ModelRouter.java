package com.sean.llm_gateway.provider;

import java.math.BigDecimal;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

import com.sean.llm_gateway.config.GatewayProperties;

/**
 * 按客户端请求里的 model 字段，找到应该由哪个上游、用哪个适配器来处理。
 *
 * 启动时就校验配置：模型指向了不存在的厂商、厂商没写类型，都直接启动失败，
 * 而不是等到线上第一个请求进来才报错（fail fast）。
 */
@Component
public class ModelRouter {

    private final GatewayProperties properties;
    private final Map<ProviderType, ProviderAdapter> adapters = new EnumMap<>(ProviderType.class);

    public ModelRouter(GatewayProperties properties, List<ProviderAdapter> adapterBeans) {
        this.properties = properties;
        adapterBeans.forEach(adapter -> adapters.put(adapter.type(), adapter));
        validate();
    }

    public Optional<ResolvedRoute> resolve(String model) {
        GatewayProperties.ModelRoute route = properties.models().get(model);
        if (route == null) {
            return Optional.empty();
        }
        GatewayProperties.Provider provider = properties.providers().get(route.provider());
        String upstreamModel = StringUtils.hasText(route.upstreamModel()) ? route.upstreamModel() : model;
        return Optional.of(new ResolvedRoute(model, upstreamModel, route.provider(), provider,
                adapters.get(provider.type()), priceOrZero(route.inputPrice()), priceOrZero(route.outputPrice())));
    }

    private static BigDecimal priceOrZero(BigDecimal price) {
        return price == null ? BigDecimal.ZERO : price;
    }

    /** 对外可用的模型列表，给 GET /v1/models 用。 */
    public Map<String, GatewayProperties.ModelRoute> models() {
        return properties.models();
    }

    private void validate() {
        properties.providers().forEach((name, provider) -> {
            if (provider.type() == null || !StringUtils.hasText(provider.baseUrl())) {
                throw new IllegalStateException("gateway.providers." + name + " needs both type and base-url");
            }
            if (!adapters.containsKey(provider.type())) {
                throw new IllegalStateException("No adapter for provider type " + provider.type());
            }
        });
        properties.models().forEach((model, route) -> {
            if (!properties.providers().containsKey(route.provider())) {
                throw new IllegalStateException(
                        "gateway.models." + model + " points to unknown provider '" + route.provider() + "'");
            }
            for (BigDecimal price : new BigDecimal[] {route.inputPrice(), route.outputPrice()}) {
                if (price != null && price.signum() < 0) {
                    throw new IllegalStateException("gateway.models." + model + " has a negative price");
                }
            }
        });
    }
}
