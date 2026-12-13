# 动态模型路由

## 做了什么

以前路由表只来自配置文件，改权重、加模型、下线一个上游都要改 `application.yml` 再滚动重启。现在：

- 管理接口 `/admin/models` 和控制台（`/console`）可以新增、修改、下线模型，改权重，看修改历史、回滚；
- 改完本实例立即生效，其他实例毫秒级收到通知，通知丢了 5 秒内靠轮询追上；
- 每个模型可以选首选上游的挑法：`weighted`（按权重随机，默认）或 `latency`（挑最近延迟最低的）。

厂商（`gateway.providers`：地址、密钥）仍然只在配置文件里。动态路由只在已经配置好的厂商之间调整：密钥不进数据库，管理口令泄露也改不了流量去哪个地址。

## 数据和生效

```
model_routes          模型名 → 路由 JSON（和 gateway.models.<name> 一样的结构）、是否下线、版本
model_route_history   每次修改：版本、操作（PUT / DISABLE / DELETE / ROLLBACK）、改成了什么、谁、什么时候
config_versions       整张路由表的版本号，每次修改加一
```

- **合并规则**：配置文件是底，数据库同名的覆盖它；数据库标记下线的，配置文件里有也不提供；删掉数据库里的那条就回到配置文件的版本。
- **写**：一个事务里版本号加一（`config_versions` 那一行的行锁让并发修改排队，版本严格递增）、写路由、写历史。写之前先用同样的代码建一次路由，不合法（指向不存在的厂商、权重全是 0、策略写错、价格为负）直接 400，不会写进去。
- **读**：一个可重复读的只读事务里读版本号和全部路由，保证"这批路由就是这个版本"。
- **换表**：路由表是不可变快照，整体替换 volatile 引用。请求要么用旧表、要么用新表，不会看到改了一半的表；正在进行的请求继续用它开始时的那张表。
- **传播**：改完的实例在 Redis 频道 `gw:routes` 发新版本号，其他实例版本比自己新就重新加载。发布订阅不保证送达，所以每个实例每 5 秒还查一次版本号。版本只往前走，通知乱序、和轮询同时触发都没关系。
- **故障**：数据库不可用时保留当前路由表继续服务，恢复后追上。数据库里某一行坏了（比如手工改成了已经删掉的厂商），跳过这一行并标成 `invalid`，其余照常生效：一行坏数据不能让整张表停在旧版本。

指标：`gateway_routing_version`。各实例的这个值应该在几秒内一致，不一致说明有实例没追上。

## 按延迟挑上游

`strategy: latency` 时：

- 每个"上游 + 上游模型"记一个首字节延迟的指数加权移动平均（α = 0.2，大约最近 10 个请求起主要作用）。非流式量到收到响应头，流式量到读到第一个有效事件，也就是网关做选择时能影响的那部分首 token 延迟；
- 90% 的请求选平均延迟最低的（权重大于 0 的里面）；10% 仍按权重随机，慢的上游也要有流量，才知道它是不是恢复了；
- 失败记一个惩罚值（当前值的 2 倍，至少 10 秒），失败的上游马上排到后面；一直失败由熔断器接管；
- 还没有数据的上游当作最快，先试一次；
- 权重为 0 的上游仍然只做备用。

为什么不直接用"最快的"：全部流量涌向最快的上游，它很快就会变慢（或者被限流），然后全部涌向下一个，来回振荡。保留 10% 探索、EWMA 平滑，是常见的折中。更进一步可以用"两个随机里挑快的"（power of two choices）或按延迟反比分配流量，目前没做。

## 接口

```bash
# 当前路由表：来源（配置文件 / 后台修改）、策略、每个上游的权重、延迟、熔断状态
curl localhost:8080/admin/models -H "X-Admin-Token: $T"

# 新增或整体替换（weight 不填当 1）
curl -X PUT localhost:8080/admin/models/gpt-fast -H "X-Admin-Token: $T" -H 'Content-Type: application/json' -d '{
  "targets": [{"provider": "openai", "upstreamModel": "gpt-4.1-mini", "weight": 3},
              {"provider": "deepseek", "upstreamModel": "deepseek-chat", "weight": 1}],
  "inputPrice": 0.4, "outputPrice": 1.6, "strategy": "latency"}'

# 只改权重（按 provider 名）：把 openai 的流量切走
curl -X PUT localhost:8080/admin/models/gpt-fast/weights -H "X-Admin-Token: $T" -H 'Content-Type: application/json' \
  -d '{"openai": 0, "deepseek": 1}'

curl -X POST   localhost:8080/admin/models/gpt-fast/disable  -H "X-Admin-Token: $T"   # 下线
curl -X DELETE localhost:8080/admin/models/gpt-fast          -H "X-Admin-Token: $T"   # 回到配置文件的版本
curl localhost:8080/admin/models/gpt-fast/history            -H "X-Admin-Token: $T"   # 历史
curl -X POST localhost:8080/admin/models/gpt-fast/rollback   -H "X-Admin-Token: $T" -H 'Content-Type: application/json' -d '{"version": 12}'
```

请求头 `X-Admin-User` 会记进历史。

## 测试

`DynamicRoutingTests`（完整链路）：新增的模型不重启就能用、发给上游的是新的上游模型名；不合法的路由 400 且不写库；改权重后流量切到另一个上游；下线后 404、回滚后恢复、历史按版本列出；另一个实例的修改通过通知、以及通知丢了靠轮询追上；数据库里一行坏数据不影响别的模型。

`RoutePlanTests`：按权重分流的比例；按延迟时约 95% 选最快的（90% 直接选 + 10% 探索里的一半）、备用永远在最后、没数据的先试、失败后被排到后面。
