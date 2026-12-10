package com.sean.llm_gateway.quota;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.stream.Stream;

import tools.jackson.databind.json.JsonMapper;

/**
 * 数据库写不进去时，用量日志的"临时仓库"：每一批落成本地目录里的一个文件，数据库恢复后再补写进去。
 *
 * 文件格式是 JSON Lines（一行一条记录），人能直接打开看，出了问题也方便手工处理。
 *
 * 两个关键点：
 * - 原子落盘：先写 .tmp 文件、fsync 刷到磁盘，再原子重命名成 .jsonl。
 *   进程写到一半崩了，留下的只会是 .tmp，补写时直接忽略，不会读到半条记录。
 * - 补写可以重复：补写成功后才删文件。如果"写库成功、删文件之前"进程崩了，下次会再补写一遍，
 *   靠 UsageLogRepository 按 request_id 去重保证不会重复记账（at-least-once 投递 + 幂等 = 恰好一次的效果）。
 *
 * 只由 UsageLogWriter 的后台线程调用，没有并发访问。
 */
public class UsageSpillStore {

    private static final String SUFFIX = ".jsonl";

    private final Path dir;
    private final JsonMapper json;

    public UsageSpillStore(Path dir, JsonMapper json) {
        this.dir = dir;
        this.json = json;
    }

    /** 把一批记录落盘，返回生成的文件。 */
    public Path spill(List<UsageRecord> batch) {
        try {
            Files.createDirectories(dir);
            // 文件名以毫秒时间戳开头，按文件名排序就是落盘顺序，补写时先补老的
            String name = String.format("usage-%013d-%s", System.currentTimeMillis(),
                    UUID.randomUUID().toString().substring(0, 8));
            Path tmp = dir.resolve(name + ".tmp");
            Path target = dir.resolve(name + SUFFIX);
            StringBuilder lines = new StringBuilder();
            for (UsageRecord record : batch) {
                lines.append(json.writeValueAsString(record)).append('\n');
            }
            try (FileChannel channel = FileChannel.open(tmp,
                    StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
                channel.write(StandardCharsets.UTF_8.encode(lines.toString()));
                channel.force(true); // 确保真的写到磁盘上，而不只是在操作系统的页缓存里
            }
            Files.move(tmp, target, StandardCopyOption.ATOMIC_MOVE);
            return target;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** 待补写的文件，最老的在前。 */
    public List<Path> pending() {
        if (!Files.isDirectory(dir)) {
            return List.of();
        }
        try (Stream<Path> files = Files.list(dir)) {
            return files.filter(p -> p.getFileName().toString().endsWith(SUFFIX)).sorted().toList();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public List<UsageRecord> read(Path file) {
        try {
            List<UsageRecord> records = new ArrayList<>();
            for (String line : Files.readAllLines(file, StandardCharsets.UTF_8)) {
                if (!line.isBlank()) {
                    records.add(json.readValue(line, UsageRecord.class));
                }
            }
            return records;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** 读不出来的文件（比如被手工改坏了）改名成 .bad 挪到一边，不再自动补写，留给人工处理。 */
    public Path quarantine(Path file) {
        try {
            Path bad = file.resolveSibling(file.getFileName() + ".bad");
            Files.move(file, bad, StandardCopyOption.ATOMIC_MOVE);
            return bad;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public void delete(Path file) {
        try {
            Files.deleteIfExists(file);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
