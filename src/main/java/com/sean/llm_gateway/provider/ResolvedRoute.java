package com.sean.llm_gateway.provider;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;

import com.sean.llm_gateway.config.GatewayProperties;

import tools.jackson.databind.node.ObjectNode;

/**
 * 一次请求查完路由之后的结果：客户端要的模型名、实际发给上游的模型名、上游配置、用哪个适配器、单价。
 *
 * @param inputPrice  美元 / 每百万输入 token，免费为 0
 * @param outputPrice 美元 / 每百万输出 token，免费为 0
 * @param requestDefaults 客户端没传时，网关替它补上的请求字段（见 GatewayProperties.ModelRoute）
 * @param dropFields      这个模型不接受、转发前删掉的请求字段
 * @param tokenCalibration 上游没返回 usage 时怎么估算 token
 */
public record ResolvedRoute(
        String alias,
        String upstreamModel,
        String providerName,
        GatewayProperties.Provider provider,
        ProviderAdapter adapter,
        BigDecimal inputPrice,
        BigDecimal outputPrice,
        Map<String, String> requestDefaults,
        List<String> dropFields,
        TokenCalibration tokenCalibration) {

    public ResolvedRoute {
        requestDefaults = requestDefaults == null ? Map.of() : Map.copyOf(requestDefaults);
        dropFields = dropFields == null ? List.of() : List.copyOf(dropFields);
        tokenCalibration = tokenCalibration == null ? TokenCalibration.DEFAULT : tokenCalibration;
    }

    public ResolvedRoute(String alias, String upstreamModel, String providerName, GatewayProperties.Provider provider,
                         ProviderAdapter adapter, BigDecimal inputPrice, BigDecimal outputPrice,
                         Map<String, String> requestDefaults, List<String> dropFields) {
        this(alias, upstreamModel, providerName, provider, adapter, inputPrice, outputPrice, requestDefaults,
                dropFields, null);
    }

    public ResolvedRoute(String alias, String upstreamModel, String providerName, GatewayProperties.Provider provider,
                         ProviderAdapter adapter, BigDecimal inputPrice, BigDecimal outputPrice) {
        this(alias, upstreamModel, providerName, provider, adapter, inputPrice, outputPrice, Map.of(), List.of());
    }

    public ResolvedRoute(String alias, String upstreamModel, String providerName, GatewayProperties.Provider provider,
                         ProviderAdapter adapter, BigDecimal inputPrice, BigDecimal outputPrice,
                         Map<String, String> requestDefaults) {
        this(alias, upstreamModel, providerName, provider, adapter, inputPrice, outputPrice, requestDefaults, List.of());
    }

    /**
     * 按这个模型的配置整理客户端请求（OpenAI 格式，在适配器翻译之前）：删掉它不接受的字段，
     * 补上客户端没传的默认值。返回副本，不改原请求：失败切换时下一个上游要拿到原样的请求。
     */
    public ObjectNode shape(ObjectNode request) {
        ObjectNode shaped = request.deepCopy();
        dropFields.forEach(shaped::remove);
        requestDefaults.forEach((field, value) -> {
            if (!shaped.has(field)) {
                putTyped(shaped, field, value);
            }
        });
        return shaped;
    }

    /** 配置里的值都是字符串：数字和 true/false 还原成 JSON 的数字和布尔，否则上游会把 "321" 当成字符串拒掉。 */
    private static void putTyped(ObjectNode target, String field, String value) {
        if (value.matches("-?\\d+")) {
            target.put(field, Long.parseLong(value));
        } else if (value.matches("-?\\d+\\.\\d+")) {
            target.put(field, Double.parseDouble(value));
        } else if (value.equals("true") || value.equals("false")) {
            target.put(field, Boolean.parseBoolean(value));
        } else {
            target.put(field, value);
        }
    }
}
