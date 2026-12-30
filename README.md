# opencodebudget

给 opencode 的任务时间预算系统。目标不是精确预估，而是**心理预期**：开工前知道大概要多久，执行中偏离能及时发现。重时间，轻费用。

## 核心理念

预估是工作流的副产品，不是独立阶段。

就像妈妈问你几点了：正常情况看一眼表，秒级完成，没人需要预估时间。发现表不走了，你说下楼买电池——心理预期变成 20 分钟。买回来发现还是不走，你说要拿去修，估计 2 小时——妈妈就知道未来 2 小时"时间服务不可用"。

每一次预期都是在分支点上顺手产生的：尝试 → 受挫 → 更新预期 → 换策略。没有"先调研再建模"的仪式，错了就更新，更新成本极低。

## 架构

四层，各干各的：

```
记录层（opencode 插件 event hook，被动）
  │  记账：每一步的 TTFT、解码速度、input/output/cache token、
  │  工具耗时、上下文大小、渠道/模型、机器指纹、任务类型
  │  输出 token 用 max_tokens 封顶；不用 MCP 做记录，
  │  因为 MCP tool 靠模型主动调用，会漏记
  ▼
预算感知（上下文注入，推）
  │  开工时直接注入："本任务预算 30 分钟，历史同类 p50 18 分钟/p90 35 分钟"
  │  偏离时注入提醒："已用 18 分钟，超 p50 了"
  │  模型不调工具也看得到——这是策略选择的前置条件
  ▼
主动查询（budget 工具，拉）
  │  模型按需调用：查某类任务、某个操作的耗时档位
  │  实现就是读 sqlite 的本地脚本，无常驻服务、无 MCP
  │  返回保持紧凑：只给 p50/p90 档位，不倒原始数据烧 token
  ▼
外部中断（hook/插件层看门狗，兜底）
   每步检查偏离，超了直接打断并注入新信息
   只管模型不自觉的时候
```

为什么四层而不是三层：工具的意义不只是查询，是给模型**策略主动性**。同样是修东西，买电池 5 分钟能接受，拆表芯修 40 分钟不能接受——这个判断只能模型自己做，看门狗做不了。外部中断是兜底：30 分钟到了直接停，但这时再选 20 分钟策略的机会已经没了。所以预算信息必须推到模型面前（开工注入、偏离提醒），不能只等它想起来调工具。

## 关键设计决策

1. **只要心理预期**：预估给档位（几分钟 / 一刻钟 / 半小时以上），不给精确数字。人对档位的信任度更高，偏差也被包容。

2. **原子确定，组合分布**：编译 5 万行代码在同一台机器、同一个仓库，耗时长期收敛为常数；不确定的是编译几次、中间插多少步 debug。记录 key 必须包含机器指纹（命令，参数模式，仓库，机器）——多机环境下 key 不带机器，分布就是混在一起的脏数据。

3. **插件是共同记忆**：你和你妈不用约定完成时间，因为你们看的是同一本账。对大模型来说，每个新 session 都是失忆的，插件就是它的账本——plan 和 build 面对同一套历史，口径一致。越用越准不是因为算法好，是因为账本越来越厚。

4. **中断是兜底，不是策略**：每步检查点对比预期，偏离（时间/token 超档位上限）→ 中断当前路径 → 换策略。但外部中断只能管模型不自觉的时候——30 分钟被停时，再选 20 分钟策略的机会已经没了。真正的策略选择必须靠模型自己，这就是预算感知层存在的理由。

5. **推拉结合**：光给工具不够。任务跑飞时模型最可能忘记调工具自查，所以关键信息必须推到上下文里（开工注入、偏离提醒），工具只负责模型主动查细节。推是前置条件，拉是补充。

6. **不做的事**：两次预估仪式、EWMA、肥尾建模等重型统计，常驻计算服务，MCP 查询层。拿精确预估的装备去打心理预期的仗，是过度工程化。工具实现就是读 sqlite 的本地脚本。

## budget 工具提供什么

历史事实查询，例如：

- 20k 上下文在 a 渠道：30 秒
- 50k 上下文在 b 渠道：25 秒
- c 模型遇到计算类问题思考时间过长：超过 50 秒

plan 阶段由插件直接注入粗档位，不用调工具；执行中模型可按需调工具查细节；超过档位上限，触发重估。

## 当前状态

记录层 V1 已可运行：插件已接入 OpenCode，数据写入本地 SQLite，查询层提供
`steps`、`tools`、`stats` 三个只读命令。

第一版止损策略：`session.usage.updated` 是 session 级累计快照，不再被当作一次
请求完成事件，也不再直接消费 step FIFO 队列。step 在同类请求的 context 边界或
`session.idle` 时以 `bounded` 质量结算。第一版曾按五分钟未活动标记
`incomplete/timeout`，现已改为下述采集实例心跳回收。查询默认只统计
`exact/bounded`，历史 V1 行保留为 `legacy`，不与新数据混算。

这版的 `total_ms` 是从本次 context 开始到边界事件的有界时长，可能包含工具
调用时间；它的目标是先阻止 usage 事件错位污染整个 session，而不是提供最终的
精确模型 stream 时长。后续再接入带 messageID 的 assistant 完成事件，替换
`bounded` 结算。

### 会话静默收尾（第一版补丁）

三天运行验证发现 `session.idle`/`session.status` 的 idle 事件从未触发结算
（V3 完成行里 `session_idle` 来源为 0），会话尾巴只能等采集器停止才回收。
补丁加入与事件投递无关的兜底：

- 记录每个 session 最近一次收到任何事件的时间（usage/message/status/工具/
  context 都算活跃）。某 session 超过 `quietMs`（默认 10 分钟）没有任何事件，
  其在途 step 以 `session_quiet` 结算，结算时刻取最后活跃时刻（真实耗时的
  下界），不取当前时刻。
- 阈值远大于最长工具执行（历史 subagent p90 约 6 分钟），活跃流不会因时长被
  误杀；超过 10 分钟完全无事件的慢工具轮次会被提前收尾，属已知取舍，
  `completion_source='session_quiet'` 可审计。
- 每种事件类型首次到达时写入 `event_shapes` 表，并在日志打一行 first-seen。
  样本只保留字段名、类型和长度：字符串一律记 `<len:N>`，provider/model 记
  稳定哈希 `<id:xxxxxxxx>`，根上带 `__shape_version`。样本里不落会话、模型、
  ID 或正文，但仍可通过样本差异发现事件形状变化。
- `event_shapes` 以 `type` 为主键，全局只保留一行；旧 `event_samples` 按
  `(type, collector_run_id)` 每个采集实例写一遍，热重载几次就会把库撑大，
  启动时会自动迁移并把旧表删除。
- WAL 只在空闲时回收：连续 `checkpointIdleMs`（默认 60 秒）没有新事件后执行
  `PRAGMA wal_checkpoint(TRUNCATE)`，正常卸载时也会尽力 checkpoint。`busy>0`
  或有实际回收量时打 `wal checkpoint busy=... log=... checkpointed=...`
  日志，失败只记录，不阻塞事件处理。

### title 收尾（第一版补丁）

title 请求既没有 `session.step.*` 事件，也没有独立的结束钩子，之前只能等
session 静默或采集器退出才收尾：实测 title 完成率只有 47%，最老一条挂了
12 分钟，还有一条 `session_quiet` 结算成 4.5 分钟的整段会话时长。补丁改用
“响应体读完”作为完成信号：

- `http.response` 里 clone 一份响应体异步读到 `done`，不阻塞驱动读取原响应。
  读完即结算为 `bounded`（`completion_source='title_response_end'`），
  `total_ms` 取 context hook 到读完的端到端实测，`token_quality='missing'`
  （title 用量不计入 session 累计，不能用快照推断）。
- 拿不到 body（实现差异、已被消费、请求中断）时不猜耗时：超过
  `titleTimeoutMs`（默认 2 分钟）没有 title 活动就标
  `incomplete/title_timeout`，不留悬挂的 `streaming`。
- title 不参与 `session.idle`/`session_quiet` 结算，避免把整个会话的后续时长
  算到这一次 title 请求头上。

### 运行观察与后续计划

第一版修复已提交，先运行一段时间收集 V2 数据，再根据实际指标决定第二版的
实现细节。观察命令：

```sh
cd query
./query stats
./query steps
```

重点观察：

- `usable` 是否持续增加，代表 V2 的 `exact/bounded` 样本正在积累；
- `suspect` 是否保持接近 0，确认不再发生 session 级级联错位；
- `streaming` 是否持续积累；
- `incomplete` 的来源是否为停止或失联的采集实例；旧记录可能仍为 `timeout`；
- `legacy` 只代表历史 V1 数据，不参与新版统计。

第二版已接入带 `assistantMessageID` 的 `session.step.*` 事件：`started` 建立
请求关联，`first-token` 记录首 token，`ended` 结算精确模型耗时并写入最终 token。
第二版开始前不回写历史 `legacy` 数据，避免把旧的错位样本伪装成精确数据。

### 下一阶段：被动 step 预测

采集健康度已经达到可以开始预测实验的条件。第一版采用 **step 预测为主、session
只做累计汇总**：每个 step 开始时根据同机器、模型、请求类型和 context bucket 的
历史 p50/p90 记录预测；step 结束后关联 `model_ms`、`step_interval_ms` 和可信单步
token 的实际值。预测结果只用于观察和对比，暂不打断请求，也不改变模型策略。

详细口径、数据表、冷启动回退、误差指标和下一轮观察目标见
[`PREDICTION_DESIGN.md`](PREDICTION_DESIGN.md)。下一轮重点是比较预测与实际的误差、
p90 覆盖率、缺失覆盖率，以及评估是否需要改进分组和预测方法。

预测观察命令：

```sh
cd query
./query predictions --since 3d
```

输出按 `kind` 和实际采用的历史分组汇总，包含 unavailable/low-confidence 数量、
model 与 step interval 的 p50 绝对误差、p90 覆盖率，以及可信 input/output token
的 p50 绝对误差。没有预测表时会明确输出 `predictions absent`，不会把旧 step
误认为已经有预测。

### 采集实例与 token 质量改进

新记录使用 `capture_version=3`。完整收到 `session.step.*` 的记录升级为
`quality=exact`；事件缺失时仍保留 `bounded` 口径。

- 每次插件启动分配独立 `collector_run_id`，在 `collector_runs` 中记录启动时间、
  每分钟心跳和停止时间。正常清理或事件订阅结束时，将该实例留下的 `streaming`
  行标记为 `incomplete/collector_stopped`。
- 本机采集实例心跳超过五分钟未更新，由下一次启动或每分钟巡检回收。仍在正常
  心跳的实例即使某个 step 超过五分钟，也不会仅凭 step 年龄被误判为超时。
  若所有采集实例都已停止，回收要等下一次启动才发生。
- 无实例身份的旧 V2 悬挂行，只回收本机、超过五分钟的记录，来源记为
  `collector_untracked`；旧 V1 行和已完成记录保持原样。旧版本采集器若仍并行
  运行，无法区分其无实例身份的慢请求，切换时应确保旧版本已卸载。
- usage 快照保存事件 ID，通过唯一索引在多个实例间去重。不同 ID 的旧时间戳
  或相同时间戳事件仍保存为原始快照，但不推进最新时间。无 ID 的事件不猜测去重。
  `collector_runs.duplicate_events` 与 `out_of_order_events` 分别记录重复、乱序次数；
  时间相同但 ID 不同的事件计入乱序，不能仅凭时间相同断定重复。

### 实例重载时的在途 step 补全

插件按 location 加载，opencode 每次热重载都会新建实例并为每个 location 分配新的
`collector_run_id`；旧实例停止时会把在途行标记为 `incomplete/collector_stopped`。
问题在于同一个模型请求还在同一个进程里继续，`session.step.ended` 稍后仍会到达，
但新实例没有旧实例的内存状态，之前只能眼看着那一行停在 `incomplete`。

现在把"行 ↔ message"的关联落到库里，让精确事件不再依赖实例身份：

- `session.step.started` 到达时，把 `message_id` 和真实起点 `model_start_at` 写入
  对应行（`started` 可能晚于 `http.response`，也可能早于它；早于时按
  session + `primary` + 2 分钟时间窗找回刚写入、还没有 `message_id` 的行，
  窗口不能再放宽：同一会话上卡住的旧行会被错认成这一次）。
- `session.step.ended` 若没有本地关联，按 `(session_id, message_id)` 从库里认领
  行；`model_ms` 用行上的 `model_start_at` 计算，起点未知时不写，宁可留着
  `incomplete` 也不猜精确耗时。
- `updateStepExact` 允许把 `incomplete/collector_stopped` 行补全为 `exact`：
  带 `messageID` 的精确事件可以救回被重载回收的行，其他完成信号仍然不行
  （`updateStepCompletion` 的限制不变）。
- title 没有对应的 ended 事件，被重载打断时无法补全，保持 `collector_stopped`。

`token_quality` 与耗时的 `quality` 独立：

| token_quality | 含义 | 单步 token 列 |
| --- | --- | --- |
| `legacy` | 旧 V1/V2，未证明单步归属 | 保留历史原值，查询不计入 |
| `missing` | 结算时没有本 step 时间窗口内的有效快照 | `NULL` |
| `ambiguous` | 窗口内有会话快照，但无法证明单步归属 | `NULL` |
| `message` | `session.step.ended` 对应 message 的最终用量 | 单步值 |
| `snapshot_delta` | 预留：可证明归属的快照差值 | 单步值 |

当前采集器在收到完整 `session.step.*` 事件时生成 `message`，否则生成
`missing/ambiguous`，不会把会话累计 token 写进单步列。
`steps --tokens` 只统计 `message/snapshot_delta` 的原始单步值，并显示有效样本数，
不再对旧数据或跨缺失步骤的累计值做差分。同一白名单还驱动 `cache_read_n`、
`cache_read p50/p90` 和 `cache_ratio`，让 0 缓存退化可见；没有可信样本时显示 `-`。
延迟到结算后的快照保留在快照表中，
不会追溯修改该 step。精确事件缺失的历史 bounded 行仍保持原有质量，不回填猜测值。

### 耗时口径与分组健康检查

`steps` 分别展示 `step_interval_ms`、`model_ms`、`ttft_ms`，每项带独立样本数：

- `step_interval_ms`：从 context 开始到下一同类 context 或 idle 的间隔，包含工具
  执行和权限等待。旧 V2/V3 的 `bounded total_ms` 仅作为这个指标的兼容来源。
- `model_ms`：由 `session.step.started` 到 `session.step.ended` 的精确模型步骤耗时，
  只读取 `quality=exact` 的明确记录。当前使用 `assistantMessageID` 关联，不依赖
  session 级 FIFO；事件缺失时不伪造 `model_ms`。
- `ttft_ms`：沿用 `http.request` 到 `http.response` 的现有测量口径。

`total_ms` 暂时保留以兼容旧数据和调用方，新记录同时写入 `step_interval_ms`。
不使用步骤间隔减 TTFT 估算解码速度，避免把工具等待误算为模型生成时间。

汇总统计之外，可按请求类型或采集实例加请求类型查看健康状态：

```sh
./query/query stats --group-by kind
./query/query stats --group-by collector
./query/query steps --tokens
```

健康分组报告完成、悬挂、未完成与回收来源，精确模型耗时、有界步骤间隔和可信
token 的有效样本数与覆盖率，以及最老悬挂记录的年龄。覆盖率分母为该组所有
step，不把缺失数据当作 0 毫秒或 0 token。健康统计只覆盖 `capture_version>=2`
的行；V1 legacy 行没有采集实例语义，不参与分组（否则 untracked 组的最老悬挂
会被几十天前的旧数据刷爆）。按实例分组还区分心跳活跃、过期、已停止和身份
未知的实例，避免仅凭总 `usable` 或 `suspect=0` 判断采集健康。

### 查询时间窗与结算来源

`steps`、`tools`、`stats` 都支持 `--since` / `--until`，窗口为左闭右开
`[since, until)`：

- `--since` 接受正的 `Nd`（如 `3d`，可带小数）或 RFC3339；`0d`、负数、
  `NaN/Inf` 和会溢出 `int64` 纳秒的时长会被拒绝。
- `--until` 只接受 RFC3339，且必须晚于 `--since`；只给 `--since` 时上界取
  当前时间，只给 `--until` 时下界不设。
- 两个参数都不给时保持全时段统计；给了任一参数时会在结果前打印
  `window since=... until=...`。
- `stats` 的 `steps/completed/usable/streaming/incomplete/legacy/suspect`、
  token 质量、session/tool 计数、采集实例汇总和 `--group-by` 健康分组使用
  同一窗口，避免汇总数字与实际分组口径不一致。
- 时间窗先过滤、再计算相邻 step：`steps` 的 suspect 判定只比较窗口内的
  下一步，不会因为窗口外样本把边界行误剔。
- `collector_runs` 按“实例生命周期与窗口有交集”统计（`started_at < until`
  且未停止或 `stopped_at > since`）；重复/乱序计数器仍是实例生命周期累计值，
  窗口只决定纳入哪些实例。

### message 去重、缓存可见性与时间趋势

`steps` 默认按 `(session_id, message_id)` 归并重试行：同一 message 只保留一条，
优先 `quality=exact`，否则取最新 `ts`。去重发生在相邻 step 判定之前，重试行不会
把其他 step 误判成 `suspect`；`--keep-duplicates` 输出重试原始视图。旧库缺少
`message_id` 列时自动退回去重前行为。

`steps --tokens` 同时输出 cache 可见性：

- `cache_read_n`：可信 usage 样本中 `cache_read` 非 NULL 的行数；
- `cache_read p50/p90`：单步 cache_read token 档位；
- `cache_ratio`：`sum(cache_read) / sum(input_tokens + cache_read)`，分母为 0
  或没有可信样本时显示 `-`。

时间趋势用 `--bucket day|hour`，按 UTC 归桶：

```sh
./query/query steps --since 3d --bucket day --tokens
./query/query stats --since 3d --bucket day
./query/query stats --since 2d --bucket hour
```

`steps` 只为有数据的桶输出分组；`stats` 在显式窗口下会枚举窗口覆盖的全部桶，
包括空桶（3 天窗口通常得到 4 个日桶，首尾截断），桶内计数之和等于窗口总数。
桶数超过 2400 时直接报错，避免误用 `--since 10000d --bucket hour` 刷屏。

结算来源汇总可单独打开：

```sh
./query/query stats --sources
```

按 `kind`、`status`、`completion_source` 输出 `capture_version>=2` 的计数，
并受同一时间窗限制。`completion_source` 为 `NULL`（或空串）时记为
`unknown`；旧库缺少该列时输出 `sources absent`，不会把“列不存在”报成 0。

### 去重、索引与存储收敛

三天实跑暴露的问题与对应修复：

- **多实例重复采集**：热重载会让同一 location 同时存在多个采集实例，同一
  `usage` 事件被重复投递。现在同一进程内先按 `(dbPath, event_id)` 判断是否
  已由其他实例写入，已写过就直接跳过；同一实例的重复仍交给数据库计数，
  `duplicate_events` 继续作为采集健康指标。
- **重复 `step.ended` 污染**：同一 `assistantMessageID` 的重试行会被重复结算
  成多条 `exact`。`settleEnded` 在结算前检查该 message 是否已有 `exact` 行，
  有则直接忽略，保证一个 message 只结算一次。
- **事件形状样本膨胀**：`event_samples` 改为 `event_shapes(type PRIMARY KEY)`，
  每种事件全局一行，形状变化时覆盖样本，不再按采集实例重复写。
- **时间窗索引**：新增 `steps(ts)`、`tool_calls(ts)`、`steps(session_id, message_id)`
  索引；`--since/--until` 由全表扫描变为范围扫描。旧的 `idx_tools_session`
  没有调用方，已删除。
- **活跃工具期间的静默收尾**：`sweepQuiet` 发现该 session 有未结束工具
  （且工具年龄小于 `toolTimeoutMs`）时暂缓 `session_quiet`，避免长 `question`
  或权限等待被按 10 分钟静默提前结算；超过 `toolTimeoutMs` 的陈旧工具视为失联，
  仍允许收尾。

### 工具异常收尾与采集器停止原因

工具调用现在在 `execute.before` 就先写一条 `status='running'` 的行，`execute.after`
再按 `(session, call_id)` 补全，`duration_ms` 用库里的 `ts` 计算——这样实例重载后
晚到的 `after` 仍能得到真实起点。异常路径都有明确来源：

| 场景 | 行状态 | completion_source | duration |
| --- | --- | --- | --- |
| 正常 before + after | `completed` | `after` | 有 |
| 只有 after | `completed` | `after_only` | `NULL`（不猜） |
| 只有 before，超 `toolTimeoutMs`（默认 30 分钟） | `incomplete` | `tool_timeout` | `NULL`；晚到的 after 可补全为真实耗时 |
| before 后实例停止/重载 | `incomplete` | `collector_stopped` | `NULL`；晚到的 after 可补全 |
| 旧库历史行 | 保持原样 | `NULL` | 原值 |

`stats` 默认多输出一行 `tool_health`（`total/completed/running/incomplete/other/timeout/after_only`），
`stats --sources` 追加 `collector_stop reason=<原因> n=<实例数>`。采集实例的
`collector_runs.stop_reason` 区分：

- `plugin_unload`：插件正常卸载/重载；
- `event_stream_end`：事件订阅正常结束；
- `lease_lost`：心跳发现租约已被其他实例接管；
- `lease_expired`：巡检回收心跳过期的实例；
- `db_error`：心跳写入数据库失败；
- `unknown`：旧数据或未记录原因。

`stats --group-by collector` 的健康行也会带上每个实例的 `stop_reason`，便于区分
“重载造成的 incomplete”和“真正失联”。

### 运维指标、title 独立质量与保留期清理

`stats` 默认多输出一行 `ops`：

- `db_size_bytes` / `wal_size_bytes`：账本与 WAL 文件大小，文件不存在时 `-`；
- `event_shapes_rows`：事件形状行数；
- `runs_per_day`：窗口内采集实例数 / 窗口天数（全时段按账本跨度，不足一天按一天）；
- `overlapping_runs`：时间区间有交集的采集实例对数，用来发现热重载叠跑。

`stats --title` 单独统计 `kind=title`：完成率、响应体可观测率
（`title_response_end` 占比）以及 `title_response_end` / `title_no_body` /
`title_clone_failed` / `title_read_failed` / `title_timeout` 等来源计数，
不与 primary 混算；旧库缺 `completion_source` 时输出 `title absent`。

保留期清理是查询层唯一的写库命令，默认 dry-run：

```sh
./query/query prune --older-than 30d            # 只统计将删除的行数
./query/query prune --older-than 30d --yes      # 在事务里真正删除
```

`prune` 按 `steps.ts`、`tool_calls.ts`、`usage_snapshots.created`、
`event_shapes.last_seen_at` 删行，只删严格早于截止点的行；`collector_runs`
只删已停止且早于保留期的实例，仍被保留期内 steps/tool_calls/usage_snapshots
引用的 `run_id` 会保留。dry-run 以只读方式打开、与实际删除行数一致；缺表/缺列
时该表输出 `skipped`，不会把“列不存在”当成 0 行。

### 工具分组、机器过滤与查询基准

- `tools` 默认只统计普通执行工具；`question`、`permission`、`subagent` 等
  交互/等待工具用 `--group wait` 单列，`--group all` 输出全部并带
  `interactive=0|1`，普通工具的 p50/p90 不再被用户思考时间放大。
- `steps` / `tools` / `stats` 都支持 `--machine <指纹>`；`stats` 的计数、
  token 质量、来源、tool_health、bucket、title 和采集实例汇总使用同一机器
  过滤（`ops` 的 db/wal 大小仍是全库文件大小）。
- `query/explain_test.go` 断言 `steps` / `tool_calls` 的时间窗命中
  `idx_steps_ts` / `idx_tool_calls_ts`，删索引的负向用例会退化为全表扫描。
- 大库基准（默认 20 万 step，`BUDGET_BENCH_ROWS=1000000` 可放大）：

```sh
cd query && go test -run '^$' -bench BenchmarkLedgerQueries -benchmem
```

基准覆盖窗口计数、steps 加载、token 质量、日分桶和 prune dry-run，用来明确
查询成本上限；`ops` 行持续观察 DB/WAL 大小，checkpoint 日志观察锁等待。
