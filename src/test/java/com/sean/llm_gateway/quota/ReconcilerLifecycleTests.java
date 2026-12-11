package com.sean.llm_gateway.quota;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Import;

import com.sean.llm_gateway.TestcontainersConfiguration;
import com.sean.llm_gateway.resilience.RedisGuard;

/**
 * Redis 连接工厂停下时（关机，或者测试里 Spring 暂停暂时不用的上下文），对账循环也停下，
 * 不会一轮轮撞上"连接工厂已停止"、把失败记进 Redis 熔断器。
 *
 * 以前的问题：按某些顺序跑测试，QuotaServiceTests 回到被暂停过的上下文时，熔断器里已经攒了几次失败，
 * 第一次成功的调用就让失败率过线、熔断器打开，后面的准入全部降级放行，6 个用例失败。
 *
 * 不加 @DirtiesContext：关闭上下文会连带停掉所有测试共用的 MySQL / Redis 容器。测试结束时上下文已经重新启动，
 * 留在缓存里没有副作用。
 */
@SpringBootTest(properties = "gateway.quota.reconcile-interval=100ms")
@Import(TestcontainersConfiguration.class)
class ReconcilerLifecycleTests {

    @Autowired
    ConfigurableApplicationContext context;

    @Autowired
    BalanceReconciler reconciler;

    @Autowired
    RedisGuard redisGuard;

    @Test
    void thePausedContextsReconcilerLeavesTheRedisBreakerAlone() throws Exception {
        assertThat(reconciler.isRunning()).isTrue();

        context.stop();   // 和 Spring 暂停上下文一样：Redis 连接工厂停了
        assertThat(reconciler.isRunning()).isFalse();
        Thread.sleep(1_000); // 以前这段时间里对账要跑 10 轮，每轮记一次失败
        context.start();

        assertThat(reconciler.isRunning()).isTrue();
        assertThat(redisGuard.state()).isEqualTo("CLOSED");
        // 恢复后的第一次 Redis 调用成功，熔断器也不该因为之前攒下的失败而打开
        redisGuard.call(() -> "ok");
        assertThat(redisGuard.state()).isEqualTo("CLOSED");
    }
}
