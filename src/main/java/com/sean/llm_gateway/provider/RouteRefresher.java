package com.sean.llm_gateway.provider;

import java.time.Duration;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.SmartLifecycle;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import com.sean.llm_gateway.resilience.RedisGuard;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;

/**
 * 让每个实例的路由表跟上数据库。
 *
 *   - 管理接口改完路由：本实例马上重新加载，再在 Redis 上发一条通知（频道 gw:routes，内容是新版本号），
 *     别的实例收到就去数据库重新加载。毫秒级生效；
 *   - 发布订阅不保证送达（实例当时和 Redis 断着、订阅还没建好），所以每个实例还定时（默认 5 秒）查一次版本号，
 *     比自己的新就重新加载。Redis 整个不可用时最多晚一个轮询周期；
 *   - 数据库不可用时保留当前路由表继续服务（路由是读多写少的配置，旧表比没有表好），恢复后自动追上。
 *
 * 版本号只往前走（ModelRouter.apply 忽略旧版本），所以通知乱序、轮询和通知同时触发都没关系。
 */
@Component
public class RouteRefresher implements SmartLifecycle {

    public static final String CHANNEL = "gw:routes";
    private static final Logger log = LoggerFactory.getLogger(RouteRefresher.class);

    private final ModelRouter router;
    private final RouteStore store;
    private final StringRedisTemplate redis;
    private final RedisGuard redisGuard;
    private final Duration interval;
    private volatile boolean running;
    private Thread poller;

    public RouteRefresher(ModelRouter router, RouteStore store, StringRedisTemplate redis, RedisGuard redisGuard,
                          @Value("${gateway.routing.refresh-interval:5s}") Duration interval, MeterRegistry meters) {
        this.router = router;
        this.store = store;
        this.redis = redis;
        this.redisGuard = redisGuard;
        this.interval = interval;
        Gauge.builder("gateway.routing.version", router, r -> r.snapshot().version())
                .description("version of the routing table this instance is serving").register(meters);
    }

    /** 从数据库重新加载（版本比当前新才换）。返回当前版本 */
    public long refresh() {
        try {
            RouteStore.Loaded loaded = store.load();
            router.apply(loaded.overrides(), loaded.disabled(), loaded.version());
        } catch (RuntimeException e) {
            log.warn("could not refresh the routing table, keeping v{}: {}", router.snapshot().version(),
                    e.getMessage());
        }
        return router.snapshot().version();
    }

    /** 管理接口改完之后调用：本实例马上加载，再通知别的实例 */
    public void changed(long version) {
        refresh();
        try {
            redisGuard.run(() -> redis.convertAndSend(CHANNEL, String.valueOf(version)));
        } catch (RuntimeException e) {
            log.warn("could not broadcast routing v{}; other instances will pick it up within {}s", version,
                    interval.toSeconds());
        }
    }

    /** 收到别的实例的通知 */
    public void onNotice(String message) {
        try {
            if (Long.parseLong(message.trim()) > router.snapshot().version()) {
                refresh();
            }
        } catch (NumberFormatException e) {
            log.warn("ignoring malformed routing notice '{}'", message);
        }
    }

    private void poll() {
        while (running) {
            try {
                Thread.sleep(interval);
                if (store.version() > router.snapshot().version()) {
                    refresh();
                }
            } catch (InterruptedException e) {
                return;
            } catch (RuntimeException e) {
                log.debug("routing version check failed: {}", e.getMessage());
            }
        }
    }

    @Override
    public synchronized void start() {
        if (running) {
            return;
        }
        running = true;
        refresh(); // 启动时先加载一次：数据库里的路由在接第一个请求之前就生效
        poller = Thread.ofVirtual().name("route-refresher").start(this::poll);
    }

    @Override
    public synchronized void stop() {
        running = false;
        if (poller != null) {
            poller.interrupt();
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }
}
