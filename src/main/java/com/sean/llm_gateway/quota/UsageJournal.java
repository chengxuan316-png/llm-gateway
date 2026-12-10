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
 * 文件组织：目录里按序号命名的段文件 seg-00000000000000000001.jsonl，一行一条 JSON 记录。
 * 写满 segmentBytes 就换下一个段。启动时总是新开一个段，不往上次可能写到一半（进程被强杀）的段后面追加。
 * 目录用文件锁独占：两个网关实例误配到同一个目录会直接启动失败，而不是互相覆盖。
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
     * @throws UncheckedIOException 磁盘写不进去（满了、坏了）。调用方必须告警：这条账单只剩日志里的一行
     */
    public void append(byte[] line) {
        ByteBuffer buffer = ByteBuffer.allocate(line.length + 1).put(line).put((byte) '\n').flip();
        lock.lock();
        try {
            if (closed) {
                throw new IllegalStateException("usage journal is closed");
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
        Segment next = open(old.seq + 1);
        active = next;
        return next;
    }

    private Segment open(long seq) throws IOException {
        FileChannel channel = FileChannel.open(file(seq),
                StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE, StandardOpenOption.APPEND);
        return new Segment(seq, channel);
    }

    private void syncLoop(Duration interval) {
        while (!closed) {
            try {
                Thread.sleep(interval);
                fsync();
            } catch (InterruptedException e) {
                return;
            }
        }
    }

    /** 把正在写的段刷到磁盘。和追加不互斥：force 期间请求线程照样能写，延迟不受影响。 */
    void fsync() {
        Segment segment = active;
        if (!segment.dirty) {
            return;
        }
        segment.dirty = false;
        try {
            segment.channel.force(false);
        } catch (ClosedChannelException e) {
            // 刚好换段：旧段在换段时已经 fsync 过了
        } catch (IOException e) {
            segment.dirty = true;
            throw new UncheckedIOException(e);
        }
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
