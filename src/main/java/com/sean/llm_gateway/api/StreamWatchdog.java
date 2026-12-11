package com.sean.llm_gateway.api;

import java.io.IOException;
import java.io.InputStream;
import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/**
 * 给一个上游响应体加时限。JDK HttpClient 的请求超时只管到收到响应头为止；之后从响应体读数据没有任何时限，
 * 上游回了 200 却一直不出字（或出了几个字后沉默），读线程会无限期挂着，客户端也一直等不到结果。
 *
 * 两段时限：
 * - 还没有有效输出时：从开始计时的绝对期限（firstEvent）。中间的 ping、只有 role 的开场 chunk 都不算，
 *   不会延长期限：一个卡住的上游完全可能一直发 ping
 * - 有过输出之后：两次输出之间的最长间隔（idle）。只要一直在出字，总时长多长都可以
 *
 * 到期时关闭上游的响应体，正在阻塞的读会抛异常或读到结尾；读的一方再看 {@link #fired()} 区分"超时"和"真的断了"。
 * 所有流共用一个定时线程，每个流只是一个定时任务。
 */
final class StreamWatchdog implements AutoCloseable {

    private static final ScheduledExecutorService TIMER = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread thread = new Thread(r, "stream-watchdog");
        thread.setDaemon(true);
        return thread;
    });

    private final InputStream body;
    private final long started = System.nanoTime();
    private final long firstEventNanos;
    private final long idleNanos;
    private final ScheduledFuture<?> task;
    private volatile long lastOutput;
    private volatile String fired;

    private StreamWatchdog(InputStream body, Duration firstEvent, Duration idle, boolean alreadyFlowing) {
        this.body = body;
        this.firstEventNanos = firstEvent.toNanos();
        this.idleNanos = idle.toNanos();
        this.lastOutput = alreadyFlowing ? started : -1;
        long period = Math.clamp(Math.min(firstEvent.toMillis(), idle.toMillis()) / 10, 10, 1000);
        this.task = TIMER.scheduleAtFixedRate(this::check, period, period, TimeUnit.MILLISECONDS);
    }

    /** 流式响应：先等第一个有效事件，之后按输出间隔计时。 */
    static StreamWatchdog forStream(InputStream body, Duration firstEvent, Duration idle) {
        return new StreamWatchdog(body, firstEvent, idle, false);
    }

    /** 非流式响应体：响应头已经到了，从现在起按读到数据的间隔计时。 */
    static StreamWatchdog forBody(InputStream body, Duration idle) {
        return new StreamWatchdog(body, idle, idle, true);
    }

    /** 有了一次有效输出（流式）或读到了数据（非流式）。 */
    void progress() {
        lastOutput = System.nanoTime();
    }

    boolean sawOutput() {
        return lastOutput >= 0;
    }

    /** 到期了没有；到期的话是哪一段（给日志和错误信息用）。 */
    boolean fired() {
        return fired != null;
    }

    String reason() {
        return fired;
    }

    private void check() {
        long now = System.nanoTime();
        long last = lastOutput;
        if (last < 0 && now - started > firstEventNanos) {
            fire("no output within " + Duration.ofNanos(firstEventNanos).toMillis() + "ms of the response");
        } else if (last >= 0 && now - last > idleNanos) {
            fire("no output for " + Duration.ofNanos(idleNanos).toMillis() + "ms");
        }
    }

    private void fire(String reason) {
        if (fired != null) {
            return;
        }
        fired = reason;
        task.cancel(false);
        try {
            body.close(); // 打断正在阻塞的读，并释放和上游的连接
        } catch (IOException ignored) {
            // 已经断了
        }
    }

    @Override
    public void close() {
        task.cancel(false);
    }
}
