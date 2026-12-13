package com.sean.llm_gateway.admin;

import java.util.LinkedHashMap;
import java.util.Map;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import com.sean.llm_gateway.provider.ModelRouter;
import com.sean.llm_gateway.quota.ClusterMembership;
import com.sean.llm_gateway.quota.DegradedLimiter;
import com.sean.llm_gateway.quota.UsageLogWriter;
import com.sean.llm_gateway.resilience.Bulkhead;
import com.sean.llm_gateway.resilience.RedisGuard;
import com.sean.llm_gateway.resilience.UpstreamHealth;

/**
 * 管理后台首页用的一次性快照（本实例）：Redis 和上游的熔断状态、是否在降级、舱壁占用、账单写库积压、路由表版本、集群实例数。
 * 受 AdminTokenFilter 保护。看趋势用 Prometheus / Grafana，这里回答"现在怎么样"。
 */
@RestController
public class AdminOverviewController {

    private final RedisGuard redisGuard;
    private final UpstreamHealth upstreams;
    private final DegradedLimiter degraded;
    private final Bulkhead bulkhead;
    private final UsageLogWriter usage;
    private final ModelRouter router;
    private final ClusterMembership cluster;

    public AdminOverviewController(RedisGuard redisGuard, UpstreamHealth upstreams, DegradedLimiter degraded,
                                   Bulkhead bulkhead, UsageLogWriter usage, ModelRouter router,
                                   ClusterMembership cluster) {
        this.redisGuard = redisGuard;
        this.upstreams = upstreams;
        this.degraded = degraded;
        this.bulkhead = bulkhead;
        this.usage = usage;
        this.router = router;
        this.cluster = cluster;
    }

    @GetMapping("/admin/overview")
    public Map<String, Object> overview() {
        Map<String, Object> billing = new LinkedHashMap<>();
        String blocked = usage.blockReason();
        billing.put("acceptingMetered", blocked == null);
        billing.put("blockReason", blocked);
        billing.put("journalLagBytes", usage.lagBytes());
        billing.put("backlogAgeSeconds", Math.round(usage.backlogAgeSeconds()));

        Map<String, Object> view = new LinkedHashMap<>();
        view.put("redis", redisGuard.state());
        view.put("degradation", degraded.status());
        view.put("upstreams", upstreams.statuses());
        view.put("bulkhead", bulkhead.snapshot());
        view.put("billing", billing);
        view.put("routingVersion", router.snapshot().version());
        view.put("models", router.plans().size());
        view.put("instances", cluster.instances());
        return view;
    }
}
