# 插件后续优化 TODO

本文档给新 session 直接接手用。先读「当前状态」，再按优先级挑一项做；每项都写了
要改的文件、验收口径和验证命令。

## 当前状态（已完成）

记录层已稳定运行，最近两轮提交：

- `90dc720` 去重与存储收敛
  - 多实例同进程 `usage` 快照去重。
  - 同一 `messageID` 只结算一条 `exact`，重复 `step.ended` 不再污染其他重试行。
  - `event_samples` 迁移为 `event_shapes(type PRIMARY KEY)`，每种事件全局一行。
  - 新增 `steps(ts)`、`tool_calls(ts)`、`steps(session_id, message_id)` 索引，
    删除无调用方的 `idx_tools_session`。
- `7aced49` 工具异常收尾与采集器停止原因
  - `execute.before` 落 `running` 行，`after` 按 `(session_id, call_id, machine)`
    用库里的 `ts` 补全耗时；缺 before 记 `after_only`。
  - 只有 before 的工具超 `toolTimeoutMs` 记 `incomplete/tool_timeout`，不伪造耗时；
    晚到 after 可补全。实例停止/重载记 `collector_stopped`。
  - `collector_runs.stop_reason`：`plugin_unload`、`event_stream_end`、`lease_lost`、
    `lease_expired`、`db_error`、`unknown`。
  - 查询层：`stats` 输出 `tool_health`；`stats --sources` 输出 `collector_stop`；
    `--group-by collector` 每行带 `stop_reason`。

当前验证基线（2026-12-04，窗口 3 天）：

- `steps` 完成率 99.9%，`suspect=0`，精确 `model_ms` 覆盖率 99%。
- `tool_health` 正常，`timeout/after_only` 持续观察应为 0。
- 账本约 14 MB；`event_shapes` 约 64 行。

已完成的查询层 P1/P2（待提交）：

- P1-1 `budget prune` 保留期清理：默认 dry-run（只读打开），`--yes` 才在事务中
  删除；按表计数后再删，`collector_runs` 只删已停止实例并保留仍被引用者，
  缺表/缺列降级为 `skipped`。
- P1-2 `steps` 默认按 `(session_id, message_id)` 去重，`--keep-duplicates`
  保留原始视图；去重先于 LEAD，suspect 不再被重试行放大。
- P1-3 `steps --tokens` 输出 `cache_read_n` / `cache_read p50/p90` /
  `cache_ratio`，无可信样本时降级为 `-`。
- P1-4 `steps` / `stats` 支持 `--bucket day|hour`；stats 显式窗口会补齐空桶。
- P1-5 `stats` 增加 `ops` 行：db/wal 大小、`event_shapes_rows`、
  `runs_per_day`、`overlapping_runs`。
- P1-6 `stats --title` 单独输出 title 完成率、响应体可观测率与 `title_*`
  来源计数，不与 primary 混算。
- P2-7 记录层空闲时 `wal_checkpoint(TRUNCATE)`，busy/回收量有日志；卸载时
  尽力 checkpoint，失败不阻塞事件。
- P2-8 `event_shapes` 样本脱敏：字符串只记 `<len:N>`，provider/model 记稳定
  哈希，根上带 `__shape_version`。
- P2-9 `tools --group exec|wait|all` 单列交互/等待工具（question/subagent 等），
  输出带 `interactive=0|1`。
- P2-10 `steps` / `tools` / `stats` 支持 `--machine`，计数/质量/来源/bucket/
  title/采集实例汇总同口径。
- P2-11 `explain_test.go` 断言时间窗命中 `idx_steps_ts` / `idx_tool_calls_ts`，
  含删索引负向用例。
- P2-12 `BenchmarkLedgerQueries` 覆盖 20 万~100 万 step 的计数/加载/分桶/
  prune dry-run 成本，配合 `ops` 与 checkpoint 日志观察长期运行。

## 验证命令（每次改动后都跑）

```sh
npm run typecheck
npm test
cd query && go test -count=1 ./... && go build -o query .
```

真实账本冒烟（只读）：

```sh
./query/query stats --since 3d
./query/query stats --since 3d --sources
./query/query stats --since 3d --group-by collector
./query/query steps --since 3d --tokens
```

注意：`query/query` 是本地构建产物，`.gitignore` 已忽略，改完 Go 代码要重新 build。

## P1：建议下一批做

### 1. ✅ 数据库保留策略 + prune 命令（已完成）

- 目标：给 `steps`、`tool_calls`、`usage_snapshots`、`event_shapes`、
  `collector_runs` 定义可配置保留期，提供 dry-run。
- 现状：查询层是严格只读；不要直接在 `steps/tools/stats` 里删数据。
- 建议实现：
  - 新增独立维护入口（Go：`query/prune.go` + `budget prune` 子命令，或单独
    `query/budget-maintain` 二进制），显式声明它是唯一的写库命令。
  - `--older-than 30d`、`--dry-run`、`--db PATH`；按表分别计数后再删。
  - `collector_runs` 只删已停止且早于保留期的实例；仍被 steps/tools 引用的
    `run_id` 不要留给查询层悬空（或保证查询层按 LEFT JOIN 降级）。
  - 不修改任何历史 `quality/token_quality/completion_source` 字段，只按时间删行。
- 验收：
  - `--dry-run` 输出每张表将删除的行数，实际执行行数一致。
  - 保留期内的行不受影响；旧库缺列时优雅降级。
  - 有 Go 单元测试（内存库）覆盖 dry-run、边界时间、缺表/缺列。
- 风险：误删账本。先做 dry-run，再加 `--yes` 之类的显式确认。

### 2. ✅ `steps` 按 message 默认去重（已完成）

- 目标：同一 `(session_id, message_id)` 的重试行默认只保留一条（优先 `exact`，
  否则最新），避免 p50/p90 和 token 样本被重复行放大。
- 现状：结算幂等只保证不再多出 `exact`，但历史/重试行仍按行计数。
- 改动：`query/stats.go` 的 `stepsCTE` 或 `buildStepsQuery` 增加去重层；
  `query/main.go` 增加 `--keep-duplicates` 保留原始视图。
- 注意：去重不能破坏 `suspect` 的相邻 step 计算；先按 message 归并，再做窗口和
  相邻比较，或明确只在输出聚合前去重。
- 验收：
  - 真实账本里已知的 15 组重复 message（43 行）在默认输出中只计一次。
  - `--keep-duplicates` 与当前输出一致。
  - 新增 Go 测试：同 message 的 bounded+exact 只选 exact。

### 3. ✅ 缓存可见性（已完成）

- 目标：`steps --tokens` 输出 `cache_read` 和缓存命中比例，让 0 缓存退化可见。
- 现状：qiniu/deepseek-v4-1-flash 约 75% 的 step、每步约 10 万未缓存 input，
  `cache_read` 接近 0，但 CLI 完全看不到。
- 改动：`query/main.go` 的 token 输出增加 `cache_read_n`、`cache_read p50/p90`
  或 `cache_ratio`（`cache_read / (input + cache_read)`，分母为 0 时显示 `-`）。
- 验收：
  - 输出包含 cache 样本数与比例；无 `cache_read` 列/全 NULL 时降级为 `-`。
  - 新增 Go 测试覆盖有值、全 NULL、分母为 0。

### 4. ✅ 时间趋势：`--bucket day|hour`（已完成）

- 目标：`stats` / `steps` 直接按天或小时输出，不用手工换 `--since`。
- 改动：`query/main.go` 增加 `--bucket day|hour`；`query/stats.go` 按
  `ts` 分桶聚合（保持现有 p50/p90 口径）。
- 验收：
  - 3 天窗口输出 4 个日桶（含首尾截断），小时桶数量正确。
  - 桶内计数之和等于原窗口总数。
  - 新增 Go 测试覆盖跨天边界和空桶。

### 5. ✅ 运维指标进 CLI（已完成）

- 目标：`stats` 暴露长期运行成本，不用每次手查 sqlite。
- 建议字段：
  - `db_size_bytes`、`wal_size_bytes`；
  - `event_shapes_rows`；
  - `runs_per_day`（窗口内）、`overlapping_runs`（时间区间有交集的实例对数）；
  - 可选：`tool_no_after`（`tool_timeout` + `running` 超阈值）。
- 改动：`query/stats.go` 增加统计函数；`query/main.go` 输出一行 `ops ...`。
- 验收：只读；文件不存在时显示 `-`；有 Go 测试。

### 6. ✅ title 独立质量指标（已完成）

- 目标：title 失败不污染 primary 健康率。
- 改动：`query/stats.go` 增加按 `kind='title'` 的
  `completion_source` 分布；`stats --sources` 或新增 `stats --title` 输出：
  完成率、`title_response_end` / `title_no_body` / `title_clone_failed` /
  `title_read_failed` / `title_timeout` 计数、响应体可观测率。
- 验收：title 与 primary 分开统计；旧库缺列时降级。

## P2：等 P1 稳定后做

## P3：被动 step 预测与实际对比

设计文档：`PREDICTION_DESIGN.md`。

第一版采用“step 预测为主、session 只做累计汇总”的方案：每个 step 开始时根据同机/同模型/kind/context 的历史 p50/p90 生成预测，结束后关联现有 `steps` 中的实际耗时和可信 token。第一版不打断、不改变策略、不做 session 最终总时长预测。

实施顺序：

1. 新增 `step_predictions` append-only 表及迁移测试；
2. 在 step 建立时写入预测快照，记录实际采用的历史分组、样本数和置信度；
3. 在 step 完成或热重载补全时关联实际值；
4. 增加只读查询，输出预测、实际、覆盖率、p50/p90 命中率和误差；
5. 运行一轮后对比 model_ms、step_interval_ms 和可信 token，评估分组、阈值与分位数方法。

当前查询命令：`cd query && ./query predictions --since 3d`。

下次观察重点：

- 预测记录和实际 step 的关联完整性；
- normal / low-confidence / unavailable 的比例；
- p50 绝对/相对误差，实际落在 p90 内的比例；
- build 与 explore、不同 model/context bucket 的系统性偏差；
- 长尾是否持续被 p90 低估；
- 是否需要改进预测分组，暂不启用打断或自动重估。

### 7. ✅ WAL checkpoint 策略（已完成）

- 观察 WAL 增长、checkpoint 耗时、`SQLITE_BUSY` 次数。
- 在插件空闲时执行 `PRAGMA wal_checkpoint(TRUNCATE)` 或 `PASSIVE`；
  失败只打日志，不阻塞事件处理。
- 验收：长时间运行后 WAL 不无限增长；lock 等待有日志可查。

### 8. ✅ `event_shapes` 进一步脱敏（已完成）

- 现在样本仍保留 `sessionID`、`messageID`、`directory` 等可关联字段。
- 目标：默认只记字段名、类型、长度；provider/model 用稳定脱敏值；
  增加结构版本号，便于比较事件形状变化。
- 验收：样本里不再出现可关联 ID；形状变化仍能检测。

### 9. ✅ `tools` 交互/等待工具单列（已完成）

- `question`、权限等待等人类交互工具目前混在普通工具耗时里
  （历史 p90 约 313s）。
- 改动：`query/main.go` 增加 `--group exec|wait|all`，或输出标记
  `interactive=`；维护一份交互工具名单。
- 验收：普通工具 p50/p90 不再被用户思考时间污染。

### 10. ✅ `--machine` 过滤（已完成）

- 表里有 `machine`，CLI 没有过滤参数。给 `steps/tools/stats` 增加
  `--machine`，便于多机账本对比。
- 验收：过滤后计数与直接 SQL 一致。

### 11. ✅ EXPLAIN 回归测试（已完成）

- 在 `query/window_test.go` 增加 `EXPLAIN QUERY PLAN` 断言：
  `steps` / `tool_calls` 的时间窗必须命中 `idx_steps_ts` / `idx_tool_calls_ts`，
  不允许退回全表扫描。
- 验收：索引存在时断言通过；删索引的负向用例能报错。

### 12. ✅ 长期运行资源基准（已完成）

- 观察内存状态、DB/WAL 大小、写入耗时、锁等待。
- 增加大数据量（如 100 万 step）下的基准测试，明确采集实例、事件形状和
  原始 step 数据的成本上限。

## 已知边界（需要单独设计，暂不排期）

- **跨进程多实例订阅去重**：当前 `usage` 去重是进程内 `(dbPath, event_id)`
  缓存；跨进程热重载仍会重复投递（数据库层能挡住重复写入）。
  `duplicate_events` 仍会增长。若要做，需设计 leader 租约或进程级 broker，
  并保证非 leader 实例的长流活跃信号不丢。
- **同 message 重试行**：默认去重（P1-2）解决查询口径；是否在写入层合并
  重试行需要单独设计，避免丢掉真实重试成本。
- **采集器停止原因**：`db_error` 只能在心跳仍可写时记录；数据库彻底不可用时
  无法落库，属已知限制。

## 建议顺序

1. P1-2（查询去重）→ P1-3（缓存可见性）→ P1-4（时间趋势），都是纯查询层改动，
   风险低、立刻能验证。
2. P1-1（保留策略）单独做，先 dry-run。
3. P1-5/P1-6 补观测。
4. P2 按需推进。
