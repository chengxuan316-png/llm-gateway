package com.sean.llm_gateway.quota;

import java.math.BigDecimal;
import java.math.RoundingMode;

/**
 * 金额计算。
 *
 * 规则：金额用 BigDecimal 计算，用 long 存储，单位是"微美元"（百万分之一美元）。
 * 不用 double：0.1 + 0.2 在 double 里不等于 0.3，钱的误差会随请求量累积。
 *
 * 一个巧合让换算很简单：单价"美元 / 每百万 token"在数值上正好等于"微美元 / 每 token"。
 */
public final class Pricing {

    private Pricing() {
    }

    /** 本次请求的费用（微美元），向上取整：宁可多收一点零头，也不能出现"免费调用"。 */
    public static long costMicros(int promptTokens, int completionTokens, BigDecimal inputPrice, BigDecimal outputPrice) {
        BigDecimal cost = inputPrice.multiply(BigDecimal.valueOf(promptTokens))
                .add(outputPrice.multiply(BigDecimal.valueOf(completionTokens)));
        return cost.setScale(0, RoundingMode.CEILING).longValueExact();
    }

    public static long usdToMicros(BigDecimal usd) {
        return usd.movePointRight(6).setScale(0, RoundingMode.DOWN).longValueExact();
    }

    public static BigDecimal microsToUsd(long micros) {
        return BigDecimal.valueOf(micros, 6);
    }
}
