package com.sean.llm_gateway.resilience;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;

import com.sean.llm_gateway.config.BulkheadProperties;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

/** 舱壁本身的语义：有界等待、队列满直接拒绝、名额只释放一次、关掉就不限制。 */
class BulkheadTests {

    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();

    private Bulkhead bulkhead(int global, int perKey, int provider, Duration maxWait, int maxQueue) {
        return new Bulkhead(new BulkheadProperties(true, global, perKey, provider, Map.of("slow", 1), maxWait,
                maxQueue), meters);
    }

    @Test
    void aWaiterGetsThePermitWhenItIsReleasedWithinMaxWait() throws Exception {
        Bulkhead bulkhead = bulkhead(10, 10, 10, Duration.ofSeconds(2), 5);
        Bulkhead.Permit first = bulkhead.provider("slow");
        assertThat(first).isNotNull();
        AtomicReference<Bulkhead.Permit> second = new AtomicReference<>();
        Thread waiter = Thread.ofVirtual().start(() -> second.set(bulkhead.provider("slow")));
        Thread.sleep(100);
        first.close();
        waiter.join(2_000);
        assertThat(second.get()).as("got the permit once it was released").isNotNull();
    }

    @Test
    void aWaiterGivesUpAfterMaxWait() {
        Bulkhead bulkhead = bulkhead(10, 10, 10, Duration.ofMillis(100), 5);
        Bulkhead.Permit held = bulkhead.provider("slow");
        long started = System.nanoTime();
        assertThat(bulkhead.provider("slow")).isNull();
        long waitedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
        assertThat(waitedMs).isBetween(90L, 1_000L);
        assertThat(meters.counter("gateway.bulkhead.rejected", "scope", "provider", "name", "slow").count())
                .isEqualTo(1);
        held.close();
    }

    @Test
    void aFullQueueIsRejectedWithoutWaiting() throws Exception {
        Bulkhead bulkhead = bulkhead(10, 10, 10, Duration.ofSeconds(5), 1);
        Bulkhead.Permit held = bulkhead.provider("slow");
        CountDownLatch queued = new CountDownLatch(1);
        Thread waiter = Thread.ofVirtual().start(() -> {
            queued.countDown();
            Bulkhead.Permit p = bulkhead.provider("slow"); // 占住唯一的排队位置
            if (p != null) {
                p.close();
            }
        });
        queued.await();
        Thread.sleep(100);
        long started = System.nanoTime();
        assertThat(bulkhead.provider("slow")).as("queue is full").isNull();
        assertThat(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started)).isLessThan(500);
        held.close();
        waiter.join(5_000);
    }

    @Test
    void theKeyLimitAppliesPerKeyAndReleasesTheGlobalPermitToo() {
        Bulkhead bulkhead = bulkhead(3, 2, 10, Duration.ZERO, 0);
        Bulkhead.Scope[] scope = new Bulkhead.Scope[1];
        Bulkhead.Permit a1 = bulkhead.enter(1L, scope);
        Bulkhead.Permit a2 = bulkhead.enter(1L, scope);
        assertThat(bulkhead.enter(1L, scope)).isNull();
        assertThat(scope[0]).isEqualTo(Bulkhead.Scope.KEY);
        assertThat(bulkhead.inFlightGlobal()).as("the rejected request gave its global permit back").isEqualTo(2);
        Bulkhead.Permit b1 = bulkhead.enter(2L, scope);
        assertThat(b1).as("another key is not affected").isNotNull();
        assertThat(bulkhead.enter(3L, scope)).isNull();
        assertThat(scope[0]).isEqualTo(Bulkhead.Scope.GLOBAL);
        a1.close();
        a1.close(); // 重复释放无害
        assertThat(bulkhead.inFlightGlobal()).isEqualTo(2);
        a2.close();
        b1.close();
        assertThat(bulkhead.inFlightGlobal()).isZero();
    }

    @Test
    void disabledMeansNoLimits() {
        Bulkhead bulkhead = new Bulkhead(new BulkheadProperties(false, 1, 1, 1, Map.of(), Duration.ZERO, 0), meters);
        Bulkhead.Scope[] scope = new Bulkhead.Scope[1];
        for (int i = 0; i < 10; i++) {
            assertThat(bulkhead.enter(1L, scope)).isNotNull();
            assertThat(bulkhead.provider("x")).isNotNull();
        }
    }
}
