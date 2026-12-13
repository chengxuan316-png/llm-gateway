#!/bin/sh
# Run from ~/llm-gateway. Two commits, then push to origin main.
set -e
cd "$(dirname "$0")/.."

git add src/main/java/com/sean/llm_gateway/quota/BalanceReconciler.java \
        src/test/java/com/sean/llm_gateway/quota/ReconcilerLifecycleTests.java
git commit -F - <<'EOF'
Stop the balance reconciler with the Redis connection factory

The reconciler ran on a plain thread started from @PostConstruct, so it kept
going when the context stopped Redis: at shutdown, and whenever Spring pauses
a cached test context. Every round then failed with "LettuceConnectionFactory
has been STOPPED" and the failure counted against the Redis circuit breaker.
Back in the context, the first successful call tipped the failure rate over
50% and opened the breaker, so admissions were waved through as degraded.

That is why QuotaServiceTests failed 6 cases in alphabetical order (macOS
file order) and passed in the order Linux happened to use.

The reconciler is now a SmartLifecycle bean: it stops before Redis and starts
after it. ReconcilerLifecycleTests pauses and resumes the context and checks
the breaker stays closed; it fails with the old thread.
EOF

git add README.md docker-compose.yml docs/monitoring.md pom.xml \
        src/main/resources/application.yml \
        src/main/java/com/sean/llm_gateway/api/ChatCompletionController.java \
        src/main/java/com/sean/llm_gateway/api/GatewayTracing.java \
        src/main/java/com/sean/llm_gateway/auth/ApiKeyAuthFilter.java \
        src/main/java/com/sean/llm_gateway/config/WebConfig.java \
        src/test/java/com/sean/llm_gateway/api/TracingTests.java \
        monitoring/grafana/provisioning/datasources/tempo.yml \
        monitoring/tempo/tempo.yml
git commit -F - <<'EOF'
OpenTelemetry tracing, stored in Tempo

Each request is a span tree: key lookup, quota admission (with its Redis
calls), one span per upstream attempt (a failover shows every attempt), the
wait for a stream's first event, relay and settlement. The root span carries
the request id, model, provider, client, outcome and attempts.

The gateway joins the caller's trace from W3C traceparent and passes it on to
each upstream attempt. Trace ids appear in every log line.

Manual spans are Micrometer Observations rather than raw Tracer spans, so
instrumented libraries (Lettuce) nest their spans under them.

Tempo and its Grafana datasource are in the monitoring profile. Export is off
by default (TRACING_EXPORT=true to send). The OTLP metrics push the starter
switches on is turned off: metrics stay on Prometheus.
EOF

git status --short
git log --oneline -3
git push origin main
