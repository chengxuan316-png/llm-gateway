package com.sean.llm_gateway.api;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Set;
import java.util.TreeMap;

import tools.jackson.databind.JsonNode;

/**
 * 一个请求"问了什么"的指纹：只用来量"完全相同的请求有多少"，决定值不值得做响应缓存，网关本身不缓存。
 *
 * 规范化：字段顺序不影响结果；去掉不改变回答内容的字段（是否流式、调用方标识）。
 * 取 SHA-256 的前 16 个十六进制字符（64 位），做统计碰撞概率可以忽略。
 */
final class RequestFingerprint {

    /** 不影响模型回答什么的字段。 */
    private static final Set<String> IGNORED = Set.of("stream", "stream_options", "user");

    private RequestFingerprint() {
    }

    static String of(JsonNode request) {
        StringBuilder canonical = new StringBuilder();
        write(request, canonical, true);
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256")
                    .digest(canonical.toString().getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest, 0, 8);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e); // 每个 JVM 都必须有 SHA-256
        }
    }

    private static void write(JsonNode node, StringBuilder out, boolean top) {
        if (node.isObject()) {
            TreeMap<String, JsonNode> sorted = new TreeMap<>();
            for (var entry : node.properties()) {
                if (!(top && IGNORED.contains(entry.getKey()))) {
                    sorted.put(entry.getKey(), entry.getValue());
                }
            }
            out.append('{');
            sorted.forEach((key, value) -> {
                out.append(quote(key)).append(':');
                write(value, out, false);
                out.append(',');
            });
            out.append('}');
        } else if (node.isArray()) {
            out.append('[');
            node.forEach(item -> {
                write(item, out, false);
                out.append(',');
            });
            out.append(']');
        } else {
            out.append(node.toString()); // 标量的 JSON 文本：字符串带引号，数字原样
        }
    }

    private static String quote(String text) {
        return '"' + text.replace("\\", "\\\\").replace("\"", "\\\"") + '"';
    }
}
