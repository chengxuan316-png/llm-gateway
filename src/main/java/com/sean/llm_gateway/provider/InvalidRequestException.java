package com.sean.llm_gateway.provider;

/** 请求本身有问题（格式错、用了上游不支持的功能），应该返回 400，而且不用去调上游。 */
public class InvalidRequestException extends RuntimeException {

    public InvalidRequestException(String message) {
        super(message);
    }
}
