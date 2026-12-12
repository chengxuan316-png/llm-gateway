package com.sean.llm_gateway.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.reset;

import java.net.URI;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

import org.junit.jupiter.api.Test;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

import com.sean.llm_gateway.auth.ApiKeyService;
import com.sean.llm_gateway.quota.UsageLogWriter;

/**
 * 账单存不进去（本地日志和数据库都写不进）时：计费 key 的请求返回 503，不发给上游；不计费的 key 照常服务。
 * 存储什么时候算"存不进去"、什么时候恢复，在 BillingFaultInjectionTests 里测；这里只测网关入口的行为。
 */
class BillingPauseTests extends GatewayTestSupport {

    @MockitoSpyBean
    UsageLogWriter usageLogWriter;

    @Test
    void meteredRequestsAreRefusedWhileBillingRecordsCannotBeStored() throws Exception {
        ApiKeyService.CreatedKey metered = apiKeyService.create(
                new ApiKeyService.KeySpec("paid", null, null, null, 1_000_000L));
        doReturn(false).when(usageLogWriter).acceptingMetered();
        try {
            HttpResponse<String> refused = send(metered.key());
            assertThat(refused.statusCode()).isEqualTo(503);
            assertThat(refused.body()).contains("billing_unavailable");
            assertThat(upstream.requestCount.get()).as("never reached the upstream").isZero();

            assertThat(send(apiKey).statusCode()).as("unmetered keys are not affected").isEqualTo(200);
        } finally {
            reset(usageLogWriter);
        }
        assertThat(send(metered.key()).statusCode()).isEqualTo(200);
    }

    private HttpResponse<String> send(String key) throws Exception {
        return client.send(HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/v1/chat/completions"))
                        .header("Content-Type", "application/json")
                        .header("Authorization", "Bearer " + key)
                        .POST(HttpRequest.BodyPublishers.ofString(
                                "{\"model\":\"gpt-test\",\"max_tokens\":20,\"messages\":[]}"))
                        .build(),
                HttpResponse.BodyHandlers.ofString());
    }
}
