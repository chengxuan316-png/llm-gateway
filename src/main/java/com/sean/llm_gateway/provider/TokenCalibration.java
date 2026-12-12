package com.sean.llm_gateway.provider;

import java.util.Locale;

/**
 * 上游没返回 usage 时怎么估算 token：用哪个分词器，结果乘多少。
 *
 * 只有 OpenAI 的分词器是公开、能在 Java 里直接用的（o200k_base 就是 GPT-4o 之后的分词器）。
 * 别家（Claude、DeepSeek）的分词器不一样，同一段文字切出来的 token 数不同，差别主要在中文上，
 * 所以中日韩文字和其它文字各有一个系数，用评测数据（真实 usage 对比估算值）拟合出来。
 *
 * @param tokenizer 分词器名（jtokkit 支持的：o200k_base、cl100k_base 等）
 * @param other     非中日韩文字部分的系数
 * @param cjk       中日韩文字部分的系数
 */
public record TokenCalibration(String tokenizer, double other, double cjk) {

    public static final TokenCalibration DEFAULT = new TokenCalibration("o200k_base", 1.0, 1.0);

    public TokenCalibration {
        tokenizer = tokenizer == null || tokenizer.isBlank() ? DEFAULT.tokenizer() : tokenizer;
        if (other <= 0 || cjk <= 0) {
            throw new IllegalArgumentException("token calibration factors must be positive");
        }
    }

    public static TokenCalibration of(String tokenizer, Double other, Double cjk) {
        double base = other == null ? 1.0 : other;
        return new TokenCalibration(tokenizer, base, cjk == null ? base : cjk);
    }

    /** 记进用量表的估算方式，比如 o200k_base*1.00/1.15：之后改了系数，旧账单是怎么算的还能查到 */
    public String label() {
        return String.format(Locale.ROOT, "%s*%.2f/%.2f", tokenizer, other, cjk);
    }
}
