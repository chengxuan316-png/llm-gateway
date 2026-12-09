package com.sean.llm_gateway.api;

import java.util.List;
import java.util.Map;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import com.sean.llm_gateway.provider.ModelRouter;

/**
 * GET /v1/models：列出网关对外提供的模型。OpenAI 的 SDK 和很多客户端（如 Cherry Studio）会调这个接口。
 */
@RestController
public class ModelsController {

    private final ModelRouter router;

    public ModelsController(ModelRouter router) {
        this.router = router;
    }

    @GetMapping("/v1/models")
    public Map<String, Object> list() {
        List<Map<String, Object>> data = router.models().entrySet().stream()
                .sorted(Map.Entry.comparingByKey())
                .map(e -> Map.<String, Object>of(
                        "id", e.getKey(),
                        "object", "model",
                        "created", 0,
                        "owned_by", e.getValue().provider()))
                .toList();
        return Map.of("object", "list", "data", data);
    }
}
