# Redis 不可用时怎么限流：三级降级

## 为什么改

原来 Redis 一不可用，准入就"失败放行"：不限流、不查余额，钱照样记账，等 Redis 恢复后对账。多实例实验里，Redis 命令超时（不是 Redis 挂了，是机器 CPU 被占满）让 RPM 40 的 key 放行了 42 个。对收费的大模型网关，放行就是真实的上游成本，失败放行等于故障期间没有上限。

反过来"失败拒绝"也不行：Redis 抖一下，所有请求都失败。这是 CAP 里典型的取舍：Redis 是限流状态的唯一副本，它不可用（分区）时，要么继续服务但不能保证全局限额准确（AP），要么保证不超额但拒绝服务（CP）。这里按故障持续时间分级，短时间偏向可用，长时间偏向成本可控。

## 三级

| 状态 | 限流方式 |
|---|---|
| Redis 正常 | Redis Lua 脚本全局限流，所有实例共用一份计数 |
| Redis 短暂异常（`max-degraded-duration` 以内，默认 30 秒） | 每个实例按本地计数限流，额度保守；计费 key 还有应急预算 |
| Redis 长时间不可用 | 计费 key 的请求返回 503，不再拿应急预算赌；不计费的 key 继续按本地额度 |

降级放行的请求照常记账，账单带待对账标记，Redis 恢复后补进 Redis 余额（见 [billing.md](billing.md)）。这里控制的是"故障期间最多放进多少流量、最多欠多少钱"。

## 本地额度怎么分

各实例看不到彼此的计数，所以每个实例只能拿一份：

```
每个实例的 RPM = floor(key 的 RPM × local-share ÷ 存活实例数)，至少 1
每个实例的应急预算 = emergency-budget ÷ 存活实例数
```

`local-share` 默认 0.5：就算每个实例都把自己那份用满，整个集群降级期间也只放行正常限额的一半。没设 RPM 上限的 key 按 `local-rpm-limit` 算。

**实例数不能写死**：扩容、缩容、实例挂掉都会变。每个实例每 5 秒在 Redis 里登记心跳，15 秒内有心跳的算存活（`ClusterMembership`）。Redis 不可用时读不到了，就用故障前看到的数。取的是最近 30 秒里见过的最大值，因为 Redis 丢了数据之后各实例要几秒才重新登记，这期间读到的数偏小（多实例实验里见过一个实例短暂以为集群只有它自己），按偏小的数分额度会超额。偏大只会更保守。

已知局限：故障期间扩容的新实例从没见过实例名单，按 `assumed-instances` 算；"至少 1"让很小的限额在很多实例下会略超（比如 RPM 2、5 个实例，每个实例 1 个，集群 5 个）。

## 每个 key 选自己的策略

`PUT /admin/keys/{id}/degradation`，`{"mode": "FAIL_CLOSED"}`，`null` 恢复默认：

| 策略 | 适合 |
|---|---|
| `FAIL_OPEN` | 内部测试 key，或者可用性要求极高、能接受故障期间超额的客户 |
| `LOCAL_FALLBACK`（默认） | 大多数 key |
| `FAIL_CLOSED` | 不能接受任何超额的 key（比如预付费额度很小的） |

## 配置

```yaml
gateway:
  degradation:
    mode: LOCAL_FALLBACK
    local-share: 0.5
    local-rpm-limit: 60
    max-degraded-duration: 30s
    emergency-budget: 100000     # 微美元，0.1 美元
    assumed-instances: 3
```

## 验证

`DegradedLimiterTests`：额度按实例数分、TPM、应急预算整个故障期间不重置、超过时长后计费 key 暂停而不计费 key 不受影响、按 key 选策略、Redis 恢复后计数清零。

多实例实验（`python3 cluster/run.py degraded`，三台网关在 Nginx 后面，暂停 Redis）：

| | 结果 |
|---|---|
| RPM 40 的 key，120 个请求同时发出 | 放行 18 个（3 个实例各 6 个，上限 40 × 0.5 = 20） |
| 计费 key，降级开始后不久 | 10 个都放行（在应急预算内） |
| 计费 key，降级 9 秒后（门槛调成 6 秒） | 10 个全部 503 |
| 不计费 key，同一时间 | 照常放行 |
| Redis 恢复后 | 降级期间的账单全部补进 Redis，两本账一致 |

失败放行的请求有单独的指标：`gateway_quota_degraded_total{decision="allowed|rejected|paused"}`。
