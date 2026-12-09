package com.sean.llm_gateway.admin;

import java.util.List;
import java.util.Map;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import com.sean.llm_gateway.resilience.RedisGuard;
import com.sean.llm_gateway.resilience.UpstreamHealth;

/**
 * 查看上游和 Redis 的熔断状态，排查"为什么某个上游没流量了"时用。受 AdminTokenFilter 保护。
 *
 *   GET  /admin/upstreams                 每个上游熔断器的状态、失败率
 *   POST /admin/upstreams/{name}/reset    确认上游已恢复后手动重置，不用等熔断时间过去
 */
@RestController
@RequestMapping("/admin/upstreams")
public class AdminUpstreamController {

    private final UpstreamHealth upstreamHealth;
    private final RedisGuard redisGuard;

    public AdminUpstreamController(UpstreamHealth upstreamHealth, RedisGuard redisGuard) {
        this.upstreamHealth = upstreamHealth;
        this.redisGuard = redisGuard;
    }

    @GetMapping
    public Map<String, Object> status() {
        List<UpstreamHealth.Status> upstreams = upstreamHealth.statuses();
        return Map.of("upstreams", upstreams, "redis", redisGuard.state());
    }

    @PostMapping("/{name}/reset")
    public ResponseEntity<?> reset(@PathVariable String name) {
        return upstreamHealth.reset(name) ? ResponseEntity.noContent().build()
                : ResponseEntity.status(HttpStatus.NOT_FOUND).body(Map.of("error",
                        Map.of("message", "No circuit breaker for upstream '" + name + "' yet",
                                "type", "invalid_request_error")));
    }
}
