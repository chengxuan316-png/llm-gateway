package com.sean.llm_gateway.api;

import java.io.IOException;

import org.springframework.stereotype.Component;

import jakarta.servlet.http.HttpServletResponse;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * 统一写 OpenAI 格式的错误响应：{"error":{"message":..,"type":..,"code":..}}。
 * 客户端 SDK 按这个格式解析错误，所以网关自己产生的错误也必须长这样。
 */
@Component
public class ErrorResponses {

    private final JsonMapper jsonMapper;

    public ErrorResponses(JsonMapper jsonMapper) {
        this.jsonMapper = jsonMapper;
    }

    public void write(HttpServletResponse response, int status, String type, String message, String code)
            throws IOException {
        ObjectNode root = jsonMapper.createObjectNode();
        ObjectNode error = root.putObject("error");
        error.put("message", message);
        error.put("type", type);
        if (code == null) {
            error.putNull("code");
        } else {
            error.put("code", code);
        }
        writeJson(response, status, jsonMapper.writeValueAsBytes(root));
    }

    public static void writeJson(HttpServletResponse response, int status, byte[] body) throws IOException {
        response.setStatus(status);
        response.setContentType("application/json");
        response.getOutputStream().write(body);
    }
}
