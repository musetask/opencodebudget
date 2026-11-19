# 24 小时运行观察与后续改进

观察基线：`788f3ce feat: track collector lifecycle and metric quality`。
计划在新版采集器实际加载并开始写入后运行至少 24 小时，再检查数据。
提交时间不等于加载时间；以 `collector_runs.started_at` 和新的 V3 记录为准。

本轮先观察采集可靠性、回收和精确事件覆盖率。`model_ms` 与可信单步 token
现在应在完整 `session.step.*` 事件出现时逐步产生；事件缺失的 bounded 行仍无
精确字段是预期状态。

## 检查方式

以下命令均在仓库根目录执行。CLI 按 `OPENCODE_BUDGET_DB`、默认全局路径读取账本，
也可通过 `--db PATH` 指定；环境变量优先于 `--db`。

```sh
./query/query stats
./query/query stats --group-by kind
./query/query stats --group-by collector
./query/query stats --tokens-only
./query/query steps --kind primary --tokens
./query/query steps --kind title --tokens
```

注意：当前 CLI 输出的是全历史统计，尚不支持最近 24 小时过滤。不能把全历史
`legacy`、`streaming` 或累计去重计数当作本轮新增数据。

需要最近 24 小时口径时，明确记录检查时刻和时区，并通过只读 SQLite 查询筛选
`ts`。下面按“最近 24 小时开始的 V3 step”分组，实际数据库路径需按环境替换：

```sh
sqlite3 -readonly PATH_TO_BUDGET_DB "SELECT kind,quality,status,completion_source,token_quality,COUNT(*) AS n FROM steps WHERE capture_version>=3 AND ts>=CAST(strftime('%s','now') AS INTEGER)*1000-86400000 AND ts<=CAST(strftime('%s','now') AS INTEGER)*1000 GROUP BY kind,quality,status,completion_source,token_quality ORDER BY kind,quality,status;"
```

这是按 step 开始时间取样，不是按完成时间取样；检查时仍在运行的 step 应单列，
不要直接当作失败。不足 24 小时的新实例也要注明实际观察时长。

## 需要观察的点

- [ ] **新版是否持续采集**：新记录具有 `collector_run_id`、`capture_version=3`，
  最新记录时间随实际使用推进；核对实例启动时间，排除仍加载旧版的情况。
- [ ] **心跳是否正常**：运行中的实例每分钟更新心跳。`active`、`stale`、`stopped`
  分开看；总汇总里的 `collector_active` 只按未标停止计数，不能替代心跳新鲜度检查。
- [ ] **正常停止是否回收**：已有自然重载、退出或订阅结束时，相关悬挂行应变为
  `incomplete/collector_stopped`，不能被晚到完成事件重新标为 completed。
- [ ] **失联回收是否生效**：本机实例心跳超过五分钟失联后，应在后续巡检或下次
  启动时被回收。所有采集器均停止期间没有巡检，不要求数据库自行改变状态。
- [ ] **慢请求是否被保留**：心跳正常的实例中，step 超过五分钟仍可保持运行，
  不应再因 step 年龄产生新的 `timeout`。旧版本历史 `timeout` 不属于新异常。
- [ ] **旧悬挂是否收敛**：本机无实例身份、超过五分钟的 V2 行应标为
  `collector_untracked`；V1 历史行不回收。确认没有旧采集器仍并行写无身份记录。
- [ ] **按类型检查收尾**：分别看 primary、title、compaction、generate 的完成、
  悬挂与回收比例。没有触发的类型注明无样本；title 仍悬挂不等于模型仍在生成。
- [ ] **长会话是否稳定**：检查有足够步骤的会话，确认没有从某点开始连续错位。
  `suspect=0` 只是边界规则未发现越界，不足以证明精确模型耗时正确。
- [ ] **重复事件是否只存一次**：相同非空事件 ID 不应在快照表重复落库；
  `duplicate_events` 增长说明重复投递被拦截，不等于存储去重失败。
- [ ] **乱序是否可见且不倒退**：晚到或相同时间戳、不同 ID 的事件保留原始快照，
  `out_of_order_events` 可增长，但最新快照时间不应倒退。相同时间戳不代表相同事件；
  无事件 ID 的快照不猜测去重，应单独记录其占比。
- [ ] **单步 token 是否诚实**：完整 `session.step.ended` 行应为
  `token_quality=message` 并有单步 token；事件缺失的 bounded 行才应为
  `missing/ambiguous`，对应 token 列保持 `NULL`；旧数据为 token `legacy`，不进入
  可信 token 统计。
- [ ] **耗时指标是否分开**：精确行写入 `model_ms`，bounded 行只写
  `step_interval_ms`，兼容 `total_ms`；工具和权限等待只影响步骤间隔，不冒充模型耗时。
- [ ] **覆盖率是否可解释**：分别记录步骤间隔、精确模型耗时、可信 token 的样本数
  与覆盖率，分母为组内全部 step；不要用一个总 `usable` 掩盖 title 或某实例的问题。
- [ ] **资源开销是否可接受**：观察快照增量、账本与 WAL 增长，以及实际是否出现
  SQLite 锁等待、写入失败或插件错误；去重不应阻塞主工作流。
- [ ] **静默收尾是否生效**（11-15 补丁后）：正常结束的会话尾巴应在静默阈值
  （默认 10 分钟）内以 `session_quiet` 完成，`streaming` 只剩真正在途的请求；
  结算时间应接近最后活跃时刻而不是巡检时刻。若有长工具轮次被提前收尾，
  统计 `session_quiet` 行的 `step_interval_ms` 与下一步间隔的关系评估阈值。
- [ ] **idle 信号是否存在**（11-15 补丁后）：查 `event_samples` 表确认
  `session.idle`、`session.status` 是否真的投递到插件、形状是什么：
  `SELECT type,first_seen_at,sample FROM event_samples WHERE type LIKE 'session%'`。
  若存在且形状与处理代码匹配但 `session_idle` 完成仍为 0，则是处理逻辑问题；
  若不存在，则精确结算需要换信号源，静默收尾继续兜底。

## 上一次观察基线

之前对 11 月 11 日 15:00 至 11 月 12 日 15:00 的检查得到：

| 项目 | 当时结果 |
| --- | --- |
| V2 step / session | 1,244 / 15 |
| bounded completed | 1,196，约 96.1% |
| incomplete / streaming | 39 / 9 |
| 检测到的完成时间越界 | 0 |
| title | 13 条：1 完成、11 超时、1 悬挂 |
| 超过五分钟仍悬挂的 V2 | 8 条，其中 7 条来自修复期间 |
| primary 步骤间隔 p50 / p90 | 约 9.4 秒 / 38.5 秒 |

这是升级前的观测快照，不是新版本的验收阈值。新版本改变了超时机制和 token
口径，不能只比较总完成率或 token 均值；应比较相同类型、实际运行时长和样本量。

## 观察结果记录

检查完成后补充以下内容，保留本轮原始口径，方便下一轮比较：

- 检查时刻、时区、窗口起止，以及新版实际运行时长。
- 新版实例数、活跃/失联/停止数，是否发生过重载或正常退出。
- 分类型新增 step 数、完成数、悬挂数、回收来源和最老悬挂年龄。
- 去重与乱序计数的本轮增量、无事件 ID 快照占比。
- `session_quiet` 完成占比与平均结算时刻偏差；`event_samples` 里 idle 类
  事件是否出现。
- 三类指标的样本数与覆盖率，以及 primary 步骤间隔 p50/p90。
- 是否还有旧版采集器、异常日志或明显资源开销。
- 哪些结论有数据支持，哪些场景尚未触发，下一步是否需要改代码。

## 以后的改进方向

1. **验证精确事件覆盖率**：观察 `session.step.started/first-token/ended/failed`
   是否在 primary、title、compaction、generate 和重试场景稳定投递；确认每条
   ended 都能关联到一个已写入 step。
2. **精确模型耗时与单步 token**：已接入 `model_ms` 与 token `message` 质量。
   继续验证流结束和工具执行结束的边界、重试是否计入，以及 `step.ended` 缺失时
   bounded 回退是否可审计。
3. **补齐 title 与失败收尾**：继续验证 title/compaction/generate 是否也发出
   step 事件；对 `session.step.failed` 增加明确的失败状态和关联记录，不依靠下一次
   context 或静默才结束。
4. **可重复的 24 小时健康报告**：给 CLI 增加时间窗口、采集版本或实例过滤，
   同时显示计数增量与覆盖率，减少手工 SQL；检查窗口边界与仍运行样本的口径。
5. **按证据优化快照成本**：若重复率或写入量明显偏高，确认订阅实例范围与事件
   来源，再考虑共享订阅、批量写入或保留策略。制定策略前不删除原始历史数据。
6. **扩展生命周期回归**：在现有测试上增加真实事件回放、多实例并发、重试、
   取消、长流、重载和失联恢复场景；确保单次异常不污染后续请求，并检验资源释放。

历史记录继续保留原有质量，不回写为 `exact` 或可信 token；模型流耗时、步骤
间隔与任务预算始终使用明确的不同口径。
