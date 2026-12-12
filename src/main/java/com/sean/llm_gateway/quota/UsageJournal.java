package com.sean.llm_gateway.quota;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Stream;

/**
 * 用量日志的本地预写日志（write-ahead log）：每条用量记录先追加到本地文件，再由 {@link UsageLogWriter} 写进数据库。
 *
 * 为什么要它：之前记录先进内存队列，进程被 kill -9 时队列里的全丢；数据库挂住时队列写满，新记录被丢弃。
 * 混沌测试里两种情况都复现了（kill -9 丢 41 条，MySQL 挂 150 秒丢 10003 条）。用户拿到了回答、Redis 扣了钱，
 * 数据库里却没有账单。现在本地文件就是缓冲区，数据库挂多久都只是积压，磁盘没满就不丢。
 *
 * 持久化分两层，代价不同：
 * - 请求线程只做一次 write()：返回后数据在内核页缓存里，进程被 kill -9 也不会丢（页缓存属于内核，不属于进程）。
 *   代价是一次加锁和一次系统调用，微秒级
 * - 后台线程每 fsyncInterval 统一 fsync 一次：防的是断电、内核崩溃。最坏丢最后这一个间隔的记录。
 *   如果让每个请求都等 fsync，延迟会多出毫秒级，这是有意的取舍
 *
 * 文件组织：目录里按序号命名的段文件 seg-00000000000000000001.jsonl，一行一条记录：
 * "c:" + 8 位十六进制的 CRC32C + 空格 + JSON。校验和防的是静默损坏：磁盘或文件系统翻了一位，
 * JSON 可能照样能解析（费用 13 变成 93），没有校验和就会悄悄记错账。校验不过的行原样挪到一边，不写库。
 * 没有前缀、以 { 开头的是升级前的旧格式，照常读。
 * 写满 segmentBytes 就换下一个段。启动时总是新开一个段，不往上次可能写到一半（进程被强杀）的段后面追加。
 * 目录用文件锁独占：两个网关实例误配到同一个目录会直接启动失败，而不是互相覆盖。
 *
 * 组提交（{@link #awaitDurable}）：需要"确认落盘再往下走"的调用方（结算前的计费记录）把自己追加到的位置交给
 * fsync 线程，fsync 线程马上刷一次，把这期间所有人追加的内容一起刷掉、一起唤醒。并发再高也只是每轮一次 fsync。
 *
 * fsync 失败后整个日志标记为损坏，之后的追加直接失败（调用方改走数据库），直到 {@link #probe} 刷盘成功：
 * Linux 上 fsync 报错后，没刷下去的页可能已经被内核丢掉，再往同一个文件里写、假装没事是不安全的。
 */
public class UsageJournal implements AutoCloseable {

    static final String PREFIX = "seg-";
    static final String SUFFIX = ".jsonl";

    private final Path dir;
    private final long segmentBytes;
    private final ReentrantLock lock = new ReentrantLock(); // 不用 synchronized：JDK 21 虚拟线程在 synchronized 里阻塞会钉住载体线程
    private final FileChannel lockChannel;
    private final FileLock dirLock;

    private volatile Segment active;
    private volatile boolean closed;
    private Thread syncer;

    /** 一共追加了多少字节（跨段累计，单调递增），和其中已经确认刷到磁盘的字节数。组提交按它们判断 */
    private volatile long appended;
    private volatile long durable;
    private final ReentrantLock syncLock = new ReentrantLock();
    private final ReentrantLock fsyncLock = new ReentrantLock();
    private final Condition syncRequested = syncLock.newCondition();
    private final Condition synced = syncLock.newCondition();
    private boolean syncPending;
    /** 最近一次 fsync 的错误；不为 null 时日志视为损坏，追加直接失败 */
    private volatile IOException broken;

    /** 故障注入（测试用）：让下一次追加或 fsync 失败，模拟磁盘满、磁盘坏 */
    volatile boolean failAppends;
    volatile boolean failFsyncs;
    /** 故障注入（测试用）：每次 fsync 前先等这么久，模拟磁盘很慢 */
    volatile long slowFsyncMillis;

    /** 正在写的段：序号、文件、已经完整写入的字节数（消费者只读到这里，不会读到半条）。 */
    static final class Segment {
        final long seq;
        final FileChannel channel;
        volatile long committed;
        volatile boolean dirty;

        Segment(long seq, FileChannel channel) {
            this.seq = seq;
            this.channel = channel;
        }
    }

    public UsageJournal(Path dir, long segmentBytes, Duration fsyncInterval) {
        this.dir = dir;
        this.segmentBytes = segmentBytes;
        try {
            Files.createDirectories(dir);
            lockChannel = FileChannel.open(dir.resolve(".lock"), StandardOpenOption.CREATE, StandardOpenOption.WRITE);
            FileLock acquired;
            try {
                acquired = lockChannel.tryLock();
            } catch (java.nio.channels.OverlappingFileLockException sameProcess) {
                acquired = null; // 同一个进程里已经有人锁了这个目录
            }
            dirLock = acquired;
            if (dirLock == null) {
                lockChannel.close();
                throw new IllegalStateException("usage journal " + dir + " is used by another gateway process; "
                        + "give each instance its own gateway.quota.usage-journal-dir");
            }
            List<Long> existing = segments(dir);
            active = open(existing.isEmpty() ? 1 : existing.getLast() + 1);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        if (!fsyncInterval.isZero()) {
            syncer = Thread.ofVirtual().name("usage-journal-fsync").start(() -> syncLoop(fsyncInterval));
        }
    }

    /**
     * 追加一条记录。返回时它已经在内核页缓存里：进程被强杀也不会丢。
     *
     * @return 追加之后的累计位置，交给 {@link #awaitDurable} 等它落盘
     * @throws UncheckedIOException 磁盘写不进去（满了、坏了），或者之前 fsync 失败过、还没恢复
     */
    public long append(byte[] payload) {
        byte[] line = frame(payload);
        ByteBuffer buffer = ByteBuffer.allocate(line.length + 1).put(line).put((byte) '\n').flip();
        lock.lock();
        try {
            if (closed) {
                throw new IllegalStateException("usage journal is closed");
            }
            if (broken != null) {
                throw new UncheckedIOException("usage journal is unusable after a failed fsync", broken);
            }
            if (failAppends) {
                throw new UncheckedIOException(new IOException("injected: no space left on device"));
            }
            Segment segment = active;
            if (segment.committed > 0 && segment.committed + buffer.remaining() > segmentBytes) {
                segment = roll(segment);
            }
            while (buffer.hasRemaining()) {
                segment.channel.write(buffer); // 文件以追加方式打开，一次写一整行
            }
            segment.committed += line.length + 1;
            segment.dirty = true;
            appended += line.length + 1;
            return appended;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } finally {
            lock.unlock();
        }
    }

    /** 换段：旧段先 fsync 再关闭，所以后台 fsync 线程不用管已经换掉的段。 */
    private Segment roll(Segment old) throws IOException {
        old.channel.force(false);
        old.channel.close();
        markDurable(appended); // 换段前写进旧段的都刷下去了
        Segment next = open(old.seq + 1);
        active = next;
        return next;
    }

    private Segment open(long seq) throws IOException {
        FileChannel channel = FileChannel.open(file(seq),
                StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE, StandardOpenOption.APPEND);
        return new Segment(seq, channel);
    }

    /** 每 interval 刷一次；有人在 awaitDurable 里等，就不等 interval、马上刷。 */
    private void syncLoop(Duration interval) {
        while (!closed) {
            syncLock.lock();
            try {
                long wait = interval.toNanos();
                while (!syncPending && !closed && wait > 0) {
                    wait = syncRequested.awaitNanos(wait);
                }
                syncPending = false;
            } catch (InterruptedException e) {
                return;
            } finally {
                syncLock.unlock();
            }
            try {
                fsync();
            } catch (RuntimeException e) {
                // 不能让 fsync 线程因为一次失败就退出：之前就是这样，失败一次之后再也没人刷盘
                // （fsync() 已经把日志标成损坏，并唤醒了等待者）
            }
        }
    }

    /** 把正在写的段刷到磁盘。和追加不互斥：force 期间请求线程照样能写，延迟不受影响。 */
    void fsync() {
        fsyncLock.lock(); // 同一时刻只有一个 fsync：否则一个清掉 dirty 还没刷完，另一个就会把位置标成已落盘
        try {
            fsyncOnce();
        } finally {
            fsyncLock.unlock();
        }
    }

    private void fsyncOnce() {
        // 先读累计位置再取段：中间换了段的话，旧段在换段时已经 fsync 过了，新段这里刷，target 之前的都落盘了
        long target = appended;
        Segment segment = active;
        try {
            if (segment.dirty) {
                segment.dirty = false;
                if (failFsyncs) {
                    throw new IOException("injected: fsync failed (EIO)");
                }
                if (slowFsyncMillis > 0) {
                    try {
                        Thread.sleep(slowFsyncMillis);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
                segment.channel.force(false);
            }
            markDurable(target);
        } catch (ClosedChannelException e) {
            markDurable(target); // 刚好换段：旧段在换段时已经 fsync 过了
        } catch (IOException e) {
            segment.dirty = true;
            broken = e;
            wakeWaiters();
            throw new UncheckedIOException(e);
        }
    }

    private void markDurable(long target) {
        syncLock.lock();
        try {
            if (target > durable) {
                durable = target;
            }
            synced.signalAll();
        } finally {
            syncLock.unlock();
        }
    }

    private void wakeWaiters() {
        syncLock.lock();
        try {
            synced.signalAll();
        } finally {
            syncLock.unlock();
        }
    }

    /**
     * 等到累计位置 position 之前的内容都刷到磁盘（组提交）。
     *
     * @return true 已经落盘；false 超时（内容仍在页缓存里，进程崩溃不丢，只怕断电）
     * @throws UncheckedIOException fsync 失败：这条记录不能当作已经落盘
     */
    public boolean awaitDurable(long position, Duration timeout) {
        if (durable >= position) {
            return true;
        }
        if (syncer == null) {
            fsync(); // 没有后台刷盘线程：自己刷
            return durable >= position;
        }
        long wait = timeout.toNanos();
        syncLock.lock();
        try {
            syncPending = true;
            syncRequested.signal();
            while (durable < position && broken == null && wait > 0) {
                wait = synced.awaitNanos(wait);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        } finally {
            syncLock.unlock();
        }
        if (durable < position && broken != null) {
            throw new UncheckedIOException("fsync failed", broken);
        }
        return durable >= position;
    }

    /**
     * 日志现在能不能用：fsync 失败过的话，再刷一次试试，成功就恢复。
     * 恢复时换一个新段：不再往出过错的文件后面追加。
     */
    public boolean probe() {
        if (broken == null) {
            return !failAppends;
        }
        lock.lock();
        try {
            if (failFsyncs || failAppends) {
                return false;
            }
            Segment old = active;
            try {
                old.channel.force(false);
                old.channel.close();
            } catch (IOException e) {
                // 旧段刷不下去：放弃它，它里面已经读到的内容由消费者照常读
            }
            active = open(old.seq + 1);
            broken = null;
            return true;
        } catch (IOException e) {
            return false;
        } finally {
            lock.unlock();
        }
    }

    /** 已经确认刷到磁盘的累计位置。测试用它模拟断电：把文件截到这里 */
    long durablePosition() {
        return durable;
    }

    long appendedPosition() {
        return appended;
    }

    // ------------------------------------------------------------ 行格式

    private static final byte[] CRC_PREFIX = {'c', ':'};
    private static final int HEADER = 2 + 8 + 1; // "c:" + 8 位十六进制 + 空格

    static byte[] frame(byte[] payload) {
        java.util.zip.CRC32C crc = new java.util.zip.CRC32C();
        crc.update(payload);
        byte[] line = new byte[HEADER + payload.length];
        String hex = String.format("%08x", crc.getValue());
        line[0] = 'c';
        line[1] = ':';
        for (int i = 0; i < 8; i++) {
            line[2 + i] = (byte) hex.charAt(i);
        }
        line[10] = ' ';
        System.arraycopy(payload, 0, line, HEADER, payload.length);
        return line;
    }

    /** 一行里真正的记录内容在哪里；校验不过时 valid 为 false */
    record Payload(int start, int length, boolean valid) {
    }

    static Payload unframe(byte[] bytes, int start, int length) {
        if (length >= HEADER && bytes[start] == CRC_PREFIX[0] && bytes[start + 1] == CRC_PREFIX[1]
                && bytes[start + 10] == ' ') {
            long expected;
            try {
                expected = Long.parseLong(new String(bytes, start + 2, 8, java.nio.charset.StandardCharsets.US_ASCII), 16);
            } catch (NumberFormatException e) {
                return new Payload(start, length, false);
            }
            java.util.zip.CRC32C crc = new java.util.zip.CRC32C();
            crc.update(bytes, start + HEADER, length - HEADER);
            return new Payload(start + HEADER, length - HEADER, crc.getValue() == expected);
        }
        // 升级前的旧格式：整行就是 JSON，没有校验和
        return new Payload(start, length, length > 0 && bytes[start] == '{');
    }

    // ------------------------------------------------------------ 给消费者用的只读视图

    Path dir() {
        return dir;
    }

    Path file(long seq) {
        return dir.resolve(String.format("%s%020d%s", PREFIX, seq, SUFFIX));
    }

    long activeSeq() {
        return active.seq;
    }

    /**
     * 这个段里可以安全读到哪里。正在写的段只读到已经完整写入的位置；
     * 其它段读到文件末尾（读的时候再丢掉末尾不完整的一行：上次进程可能死在写一半的时候）。
     */
    long readableEnd(long seq) throws IOException {
        Segment segment = active;
        if (segment.seq == seq) {
            return segment.committed;
        }
        return Files.size(file(seq));
    }

    static List<Long> segments(Path dir) throws IOException {
        if (!Files.isDirectory(dir)) {
            return List.of();
        }
        try (Stream<Path> files = Files.list(dir)) {
            return files.map(p -> p.getFileName().toString())
                    .filter(name -> name.startsWith(PREFIX) && name.endsWith(SUFFIX))
                    .map(name -> Long.parseLong(name.substring(PREFIX.length(), name.length() - SUFFIX.length())))
                    .sorted()
                    .toList();
        }
    }

    /** 正常停机：刷盘、关文件、释放目录锁。 */
    @Override
    public void close() {
        lock.lock();
        try {
            if (closed) {
                return;
            }
            closed = true;
            if (syncer != null) {
                syncer.interrupt();
            }
            wakeWaiters();
            active.channel.force(false);
            active.channel.close();
            dirLock.release();
            lockChannel.close();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } finally {
            lock.unlock();
        }
    }

    /** 测试用：模拟进程被强杀——不刷盘、不做任何收尾，只放掉文件句柄和锁，好让"重启后的进程"能打开同一个目录。 */
    void abandonForTest() throws IOException {
        closed = true;
        if (syncer != null) {
            syncer.interrupt();
        }
        active.channel.close();
        dirLock.release();
        lockChannel.close();
    }
}
