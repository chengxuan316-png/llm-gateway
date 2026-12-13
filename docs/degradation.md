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
每个实例的应急预算 = emergency-budget ÷ 存活实例数（每个预算窗口一份，默认 1 小时）
```

`local-share` 默认 0.5：就算每个实例都把自己那份用满，整个集群降级期间也只放行正常限额的一半。没设 RPM 上限的 key 按 `local-rpm-limit` 算。

**实例数不能写死**：扩容、缩容、实例挂掉都会变。每个实例每 5 秒在 Redis 里登记心跳，15 秒内有心跳的算存活（`ClusterMembership`）。Redis 不可用时读不到了，就用故障前看到的数。取的是最近 30 秒里见过的最大值，因为 Redis 丢了数据之后各实例要几秒才重新登记，这期间读到的数偏小（多实例实验里见过一个实例短暂以为集群只有它自己），按偏小的数分额度会超额。偏大只会更保守。

已知局限：故障期间扩容的新实例从没见过实例名单，按 `assumed-instances` 算；"至少 1"让很小的限额在很多实例下会略超（比如 RPM 2、5 个实例，每个实例 1 个，集群 5 个）。

## Redis 反复抖动

改之前，故障的边界是"第一次准入失败"到"第一次准入成功"，应急预算按故障算、恢复时清零。Redis 断 1 秒、好 1 秒地抖下去，
每次都是一次新故障：预算每次重给，"超过 30 秒算长时间故障"的计时也每次清零，永远到不了暂停计费请求那一步。
`flappingRedisDoesNotRefillTheEmergencyBudget` 在旧逻辑上抖 10 次能花掉 10 份预算。

现在三条规则：

1. **恢复有滞后**：看到 Redis 成功（请求或者心跳）之后，要连续 `recovery-period`（30 秒）没有再出错，这次故障才算结束。
   期间再出错算同一次故障，长时间故障的计时接着走。光是"很久没有出错"不算恢复，可能只是很久没有请求；
   每 5 秒一次的实例心跳会报告 Redis 的状态，所以没有请求时也能看到恢复，心跳失败会打断"连续健康"的计时。
2. **预算按固定窗口算**：每个 key 每 `budget-window`（1 小时）一份，和故障次数无关。一小时里抖多少次都只有一份。
3. **累计时长有上限**：每次断 20 秒、好 40 秒（每次都真的恢复了，也都没到 30 秒的门槛），一小时里累计降级超过
   `max-degraded-per-window`（2 分钟）也暂停计费请求。

指标：`gateway_quota_degraded_episodes_total`（故障次数，滞后期内的抖动算一次）、`gateway_quota_degraded_time_seconds_total`
（累计降级时间）、`gateway_quota_degraded_active`（当前是否在降级）。抖动表现为 episodes 涨得快而每次 time 很短，可以对 episodes 的增长率告警。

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
    recovery-period: 30s
    budget-window: 1h
    max-degraded-per-window: 2m
```

## 验证

`DegradedLimiterTests`：额度按实例数分、TPM、应急预算整个窗口不重置、超过时长后计费 key 暂停而不计费 key 不受影响、按 key 选策略；
抖动：抖 10 次只有一份预算且只算一次故障、抖动的故障照样计时到暂停、频繁短故障累计到上限暂停、没有成功的空档不算恢复、
心跳失败打断恢复计时、真正恢复后长故障计时重来但同一小时预算不再给。把"恢复滞后"和"按窗口算预算"去掉，其中 4 个测试失败。

多实例实验（`python3 cluster/run.py degraded`，三台网关在 Nginx 后面，暂停 Redis）：

| | 结果 |
|---|---|
| RPM 40 的 key，120 个请求同时发出 | 放行 18 个（3 个实例各 6 个，上限 40 × 0.5 = 20） |
| 计费 key，降级开始后不久 | 10 个都放行（在应急预算内） |
| 计费 key，降级 9 秒后（门槛调成 6 秒） | 10 个全部 503 |
| 不计费 key，同一时间 | 照常放行 |
| Redis 恢复后 | 降级期间的账单全部补进 Redis，两本账一致 |

失败放行的请求有单独的指标：`gateway_quota_degraded_total{decision="allowed|rejected|paused"}`。
