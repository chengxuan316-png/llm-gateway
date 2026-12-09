package com.sean.llm_gateway.auth;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.HexFormat;

/**
 * 虚拟 key 的生成和哈希。
 *
 * 为什么用 SHA-256 而不是 bcrypt：bcrypt 故意算得慢（约 100ms），是为了防止暴力破解
 * 用户自己起的弱密码。我们的 key 是 256 位随机数，根本没法暴力破解，用快速哈希就够了，
 * 而且每个请求都要算一次，不能慢。
 */
public final class ApiKeys {

    public static final String PREFIX = "sk-gw-";
    private static final SecureRandom RANDOM = new SecureRandom();

    private ApiKeys() {
    }

    /** sk-gw- 加 43 个 URL 安全字符（32 字节随机数的 Base64）。 */
    public static String generate() {
        byte[] bytes = new byte[32];
        RANDOM.nextBytes(bytes);
        return PREFIX + Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }

    public static String sha256Hex(String key) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(key.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is always available", e);
        }
    }

    /** 展示用的前缀，比如 sk-gw-Ab3x，足够人工辨认是哪个 key，又泄露不了什么。 */
    public static String displayPrefix(String key) {
        return key.substring(0, Math.min(key.length(), PREFIX.length() + 4));
    }
}
