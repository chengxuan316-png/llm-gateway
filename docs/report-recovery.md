# 故障恢复报告

网关会遇到的每一类故障：怎么发现的、怎么恢复的、用什么验证的、结果如何。
"不变量"始终是这三条（计费相关的故障都按它们核对）：

1. **每个请求最多一条账单**；客户端看到成功的请求恰好一条（不白干、不重复收）；
2. **MySQL 余额 = 初始余额 + 充值 − 账单费用之和**；
3. **Redis 余额 = MySQL 余额**，且没有待对账的行（两本账一致）。

验证分四层：单元 / 集成测试（真实 MySQL、Redis、Kafka，Testcontainers）、计费故障注入（`BillingFaultInjectionTests`）、
多实例实验（`cluster/run.py`，3 网关 + Nginx）、混沌测试（`chaos/run.py`，压测中 pause / kill）。

## 总览

| 类别 | 故障数 | 全部恢复到不变量成立 | 恢复方式 |
|---|---|---|---|
| 网关进程崩溃 | 8 个崩溃点 + 断电 | 是 | 本地预写日志 + 检查点重放 + 幂等对账 |
| Redis | 7 种 | 是 | 熔断 → 三级降级 → 版本化重建 → 对账 |
| MySQL | 4 种 | 是 | 日志积压 → 暂停计费 → 恢复后补写 |
| 磁盘 / 日志文件 | 6 种 | 是 | CRC 校验、坏行挪走、检查点回退、同步写库 |
| 上游厂商 | 6 种 | 是（客户端拿到明确的错误或切换后的结果） | 熔断、失败切换、首字 / 出字超时、舱壁 |
| 客户端 | 2 种 | 是 | 断开即停止上游、释放名额、按实际输出计费 |
| Kafka 账单通道 | 6 种 | 是 | 本地日志兜底、位移回退、死信 |
| 并发与竞态 | 5 种 | 是 | 行锁顺序、版本号、批内去重 |

## 1. 网关进程崩溃

计费流程：预扣 → 记账（fsync）→ Redis 结算 → 追加结算结果 → 写库 → 检查点。在每两步之间注入 kill -9，在同一个日志目录上"重启"，再核对不变量。

| 崩溃点 | 恢复后 | 靠什么恢复 | 测试 |
|---|---|---|---|
| 预扣后、记账前 | 0 条账单，两边都没扣 | 预扣过期由别的实例退回 | `crashAfterReservingBeforeRecording` |
| 记账后、fsync 前 | 1 条，两边一致 | 进程崩溃不丢页缓存 | `crashAfterRecordingBeforeFsync` |
| fsync 后、结算前 | 1 条，对账补上 | 重放时没有结算结果 → 待对账 | `crashAfterFsyncBeforeSettling` |
| 结算后、结果行前 | 1 条，对账跳过 | Redis 账户里的"已结算"标记 | `crashAfterSettlingBeforeTheResultIsWritten` |
| 结算后崩溃，然后 Redis 数据全丢 | 1 条，扣在重建的余额上 | 标记和余额同在一个 hash，一起丢；重建带新版本，账单版本落后 → 对账 | `crashAfterSettlingThenRedisLosesAllItsData` |
| 结算后崩溃，然后充值删了账户 | 1 条 | 同上 | `crashAfterSettlingThenATopUpDropsTheAccount` |
| 结果行后、写库前 | 1 条 | 检查点重放 | `crashAfterTheResultBeforeTheDatabaseWrite` |
| 写库后、检查点前 | 1 条（重放被去重） | 按 request_id 去重 | `crashAfterTheDatabaseWriteBeforeTheCheckpoint` |
| 结算后断电（页缓存丢失） | 1 条 | "先落盘再结算"：没落盘的根本没结算 | `crashAt(SETTLED, powerLoss)` |
| **对照组**：关掉"先落盘再结算"再断电 | **0 条账单，Redis 扣了 50** | — | 证明测试抓得到问题 |
| 多实例下 kill -9 一台再拉起（压测中） | 6,388 个请求每个恰好一条账单 | 同上，加上别的实例退回它的预扣 | `cluster/run.py kill` |

把结算顺序改回"先扣钱再记账"，15 个崩溃实验里 7 个失败；把标记改回独立的带过期时间的 key，组合故障测试复现出 Redis 比 MySQL 少 50（重复扣费）。

## 2. Redis

| 故障 | 发现 | 期间怎么办 | 恢复后 | 验证 |
|---|---|---|---|---|
| 连不上 / 挂住 | 命令 200ms 超时、熔断器打开 | 每个 key 选：拒绝 / 本地额度（按存活实例数分、应急预算）/ 放行；计费 key 超过 30 秒暂停（503） | 准入恢复走 Redis，降级期间的账单按待对账补进 | `DegradedLimiterTests`、`cluster/run.py degraded`（集群放行 18，上限 20） |
| 反复抖动 | 同上 | 连续健康 30 秒才算恢复；应急预算每小时一份；累计降级 2 分钟暂停计费 key | 抖 10 次只算一次故障、只有一份预算 | `flappingRedisDoesNotRefillTheEmergencyBudget` 等 6 个 |
| 数据全丢（FLUSHALL、没持久化的重启） | 账户不存在 | 下一个准入从 MySQL 重建（版本加一），快照里待对账的账单直接标成已结算 | 两本账一致 | `concurrentRequestsTopUpsAndARedisWipeKeepTheLedgersEqual`、`cluster/run.py topup` |
| 结算失败 | Lua 返回错误 / 超时 | 账单按待对账入库 | 对账补上一次 | `BillingFaultInjectionTests` |
| 结算其实执行了，网关超时以为失败 | — | 按待对账入库 | 对账看到标记，跳过 | 同上 |
| 内存淘汰 | 启动检查 `maxmemory-policy` | allkeys-* 打警告，配置了就拒绝启动 | — | `RedisEvictionCheckTests` |
| 命令很慢（但握手正常） | 每条命令 200ms 超时（握手单独 2 秒） | 当作不可用 | — | `RedisTimeoutTests` |

## 3. MySQL

| 故障 | 期间怎么办 | 恢复后 | 验证 |
|---|---|---|---|
| 断 20 秒 | 账单留在本地日志，请求照常 | 写库线程从检查点补写 | `chaos/run.py mysql`（约 8,000 请求） |
| 断 150 秒 | 同上；积压超过 1 小时会暂停计费请求 | 补写 | `chaos/run.py mysql-long`（约 33,000 请求；改之前 10,003 条没计费） |
| 日志和数据库都坏了 | 不扣钱、不记账；计费请求暂停 | 数据库恢复后自动恢复接收 | `whenNeitherTheJournalNorTheDatabaseWorksNothingIsChargedAndMeteredRequestsPause` |
| 死锁（重建余额和写账单） | 统一加锁顺序（api_keys 行 → usage_logs 行），按主键更新 | 余额重建死锁时整体回滚、重试一次 | `aDeadlockIsRetriedOnce`、`cluster/run.py topup` |

## 4. 磁盘和本地日志

| 故障 | 处理 | 验证 |
|---|---|---|
| 写不进（磁盘满） | 改为同步写库；磁盘用到 80% 告警，STRICT 模式下用到 95% 暂停计费请求 | `strictPausesMeteredRequestsWhenTheDiskIsNearlyFullOrTheBacklogIsTooOld` |
| fsync 失败 | 拒绝后续追加（那个文件落盘多少已经说不清），同步写库；探测成功后换新段继续 | `afterAFailedFsyncTheJournalRefusesWritesUntilAProbeSucceedsThenStartsANewSegment` |
| 一行被改坏（数字被翻转） | CRC32C 校验不过，挪到 `bad-lines.jsonl`，不按错的金额记账 | `aFlippedDigitIsCaughtByTheChecksumInsteadOfBilledWrong` |
| 崩溃留下半行 | 跳过 | `aTornFrameAtTheEndOfASegmentIsSkipped`、`aTornLastLineFromACrashIsSkippedAndABadLineIsSetAside` |
| 检查点损坏 | 从最老的段重放，按 request_id 去重 | `aCorruptCheckpointReplaysFromTheOldestSegmentWithoutBillingTwice` |
| 两个实例配了同一个目录 | 文件锁，第二个启动失败 | `twoInstancesCannotShareAJournal` |

## 5. 上游厂商

| 故障 | 处理 | 验证 |
|---|---|---|
| 返回 5xx / 429 | 换下一个候选上游；失败率高了熔断，之后跳过 | `openCircuitSkipsTheFailingUpstreamEntirely`、跨项目端到端 `gateway_failover.py`（主上游 503 → 只有那一轮切到备用、工具只执行一次、账单记在备用上游） |
| 响应头来了、首字一直不来 | 首字超时（60 秒）后换备用上游；所有上游都没出字，客户端拿到错误状态 | `anUpstreamSilentAfterItsHeadersIsAbandonedForTheBackup`、`whenEveryUpstreamDiesBeforeOutputTheClientGetsAnErrorStatus` |
| 出了几个字后停住 | 出字间隔超时（30 秒）结束流，按已输出的结算一次；慢但持续出字的不会被误切；非流式响应体卡住超时、不计费 | `anUpstreamSilentAfterItsFirstTokenEndsTheStreamAndSettlesOnce`、`aSlowButSteadyStreamIsNotCutOff`、`aNonStreamBodyThatStallsTimesOutWithoutCharging` |
| 完全挂住、在途请求越堆越多 | 每个上游的舱壁：满了切别的上游，都满了 503 快速失败 | `aHungUpstreamOnlyFillsItsOwnCompartment`；对照实验：不开舱壁正常请求 0/300，开了 2091/0 |
| 一个租户占满并发 | 每个 key 的舱壁，429 | `oneKeyCannotTakeEveryoneElsesCapacity` |
| 路由配置写坏 | 写入前校验（400）；数据库里坏一行只跳过那一行 | `anInvalidRouteIsRejectedAndNotStored`、`anUnreadableRowDoesNotTakeTheRestDown` |

## 6. 客户端

| 故障 | 处理 | 验证 |
|---|---|---|
| 流式中途断开 | 停止读上游、关闭上游连接；按已输出的部分计费；舱壁名额释放 | `clientDisconnectMidStreamCancelsUpstream`、`aClientThatDisconnectsGivesItsPermitsBack` |
| 慢请求被提前释放 | 按实际费用结算一次 | `aSlowRequestReleasedEarlyStillPaysExactlyItsCost` |

## 7. Kafka 账单通道（可选）

| 故障 | 处理 | 验证 |
|---|---|---|
| Kafka 不可用 | 发送失败不推进检查点，账单留在本地日志，恢复后补发 | `whenKafkaIsDownBillsWaitInTheJournal` |
| 同一批投递两次 | 按 request_id 去重 | `aBatchDeliveredTwiceIsBilledOnce` |
| 消息读不懂（坏 JSON、`{}`、`null`、缺字段） | 写库前结构校验，原样转死信（带原因和原位置），跳过继续 | `anUnreadableBatchGoesToTheDeadLetterTopicAndDoesNotBlockThePartition`（24 条坏消息后的真账单照常入库） |
| 数据库不可用 | 退回位移、退避重试，不送死信 | `aDatabaseOutageRewindsTheOffsetAndTheBatchIsWrittenOnceTheDatabaseIsBack` |
| 死信也发不出去 | 不跳过，整条重试 | `ifTheDeadLetterTopicIsDownTheMessageIsNotSkipped` |
| 同一批里同一个 request_id 出现两次 | 计费内容相同留一条；不同（金额、key 不一样）的全部转死信，其余照常写；同一条消息连续撞唯一索引 3 次以上也转死信，次数按分区分别记 | `theSameBillTwiceInOneBatchIsWrittenOnce`、`conflictingCopiesOfOneRequestGoToTheDeadLetterTopicAndTheRestIsWritten`、`aMessageThatKeepsHittingTheUniqueIndexIsEventuallyParked`、`retryCountsAreKeptPerPartition` |
| 消费线程出意外 | 重建客户端继续消费；线程真的退出时如实报告、可以重新启动 | `anUnexpectedClientFailureRebuildsTheClientsAndCarriesOn`、`ifTheThreadDiesItSaysSoAndCanBeStartedAgain` |

批内重复 ID 这一条是 review 实测出来的：改之前两条相同 ID 的新账单一起插入撞唯一索引、整批回滚，撞唯一索引又被当成可以重试，
消费者无限重试、整个分区卡住，记录数一直是 0。同一个修复也加在了不经过 Kafka 的写库线程上（冲突的记录挪到 `conflicting-duplicates.jsonl`，fsync 确认之后才推进检查点：
`ifTheConflictingRecordsCannotBeSetAsideTheCheckpointStaysWhereItIs`；写库重试时不重复挪：`retryingADatabaseWriteDoesNotSetTheSameConflictsAsideTwice`）。

下面三个问题也是 review 实测出来的：两个分区交替失败时共用的重试计数互相清零（各试 6 次、死信 0 条）；
隔离文件写不进时检查点照样推进（重启后冲突记录两头都没有）；消费线程意外退出后 `isRunning()` 仍是 true、`start()` 拉不起来。

## 8. 并发与竞态

| 竞态 | 后果（修之前） | 修法 | 验证 |
|---|---|---|---|
| 充值删余额时有请求在途 | 新余额上又退了一次旧预扣，多出 2 × 210（实测 1820，应为 1400） | 预扣和余额放在同一个账户 hash，重建时一起换掉 | `aTopUpWhileRequestsAreInFlightDoesNotRefundTheirReservationsTwice` |
| 充值、重建、结算三者交错 | 实测多扣 50 | MySQL 分配余额版本号，写库时版本落后的转对账 | `topUpThen*` 三个、`BillingRaceHttpTests`（并发 HTTP 3 轮） |
| 多实例同时对账 | 可能重复补 | `FOR UPDATE SKIP LOCKED` 认领 + 标记幂等 | `cluster/run.py reconcile`（applied 85、skipped 0） |
| 多实例共用限流计数 | 可能突破 RPM | Lua 原子检查并加一 | `cluster/run.py ratelimit`（放行恰好 40） |
| 本地缓存不一致 | 禁用的 key 还能用 | Redis 发布订阅失效，最慢 28ms | `cluster/run.py cache` |

## 还没覆盖到的

- **整台机器连盘丢失**：默认（直写 MySQL）时，本地日志里还没写库的账单会丢，而 Redis 已经扣了钱；打开 Kafka 后缩小到一个批次。彻底解决需要在请求路径上同步写有副本的存储，代价是每个请求多一次跨机器往返。
- **Redis 主从切换丢写**：异步复制下切换可能丢掉最近的结算。账户整个丢失可以恢复（重建），但"标记丢了而余额是旧的"这种部分丢失没有测；需要 `WAIT` 或者接受这个窗口。
- **跨机房**：所有实验都在一台机器上，网络分区只用 `docker pause` 模拟。
- **长时间运行**：最长 30 分钟，没有做过几小时到几天的稳定性测试。
