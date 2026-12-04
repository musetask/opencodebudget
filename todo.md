# 插件后续优化 TODO

本清单承接第一优先级改动：title 失败原因、插件内存状态清理和查询时间窗口已经完成。

## 已完成：P0/P1 去重与存储收敛

- [x] **多实例重复 usage 去重**：同进程内按 `(dbPath, event_id)` 跳过已被其他
      实例写入的快照，减少重复事务；同实例重复仍计入 `duplicate_events`。
- [x] **step 结算幂等**：`settleEnded` 发现该 `messageID` 已有 `exact` 行时直接
      忽略，重复 `step.ended` 不再把同一 message 的其他行也改成 exact。
- [x] **事件形状样本收敛**：`event_samples` 迁移为 `event_shapes(type PRIMARY KEY)`，
      每种事件全局一行；旧表迁移后删除并回收空间。
- [x] **时间字段索引**：新增 `steps(ts)`、`tool_calls(ts)`、
      `steps(session_id, message_id)`；删除无调用方的 `idx_tools_session`。
      用 `EXPLAIN QUERY PLAN` 确认时间窗走范围扫描。
- [x] **避免活跃工具触发 session 静默收尾**：`sweepQuiet` 识别该 session 是否有
      未结束工具，工具在 `toolTimeoutMs` 内时暂缓结算；补了回归测试。
- [x] **补齐工具调用异常收尾**：`execute.before` 落 `running` 行，`after` 按
      `(session, call_id)` 补全；超时记 `tool_timeout`，缺 before 记 `after_only`，
      重载晚到的 after 可补全 `collector_stopped`，全程不伪造 `duration_ms`。
- [x] **细分采集器停止原因**：`collector_runs.stop_reason` 区分 `plugin_unload`、
      `event_stream_end`、`lease_lost`、`lease_expired`、`db_error`；查询层
      `stats --sources` 与 `--group-by collector` 都会输出。

## 第二优先级：运行可靠性与诊断

（当前没有未完成项。）

## 第三优先级：长期运行维护与数据治理

- [ ] **增加数据库保留策略**
  - 为 steps、tool_calls、usage_snapshots、event_shapes 和 collector_runs 定义
    可配置的保留期限。
  - 默认只清理明确过期的数据，不回写、不修改历史质量字段。
  - 清理前提供 dry-run 或数量预览，避免误删账本。

- [ ] **制定 WAL checkpoint 策略**
  - 观察 WAL 文件增长、checkpoint 耗时和 SQLite 锁等待。
  - 在安全时机执行 checkpoint，避免影响插件主流程。
  - 对 checkpoint 失败只记录诊断信息，不阻塞事件处理。

- [ ] **进一步脱敏 event_shapes**
  - 默认只记录事件字段名、类型和长度，不保留 session ID、message ID 等可关联标识。
  - 对 provider、model 等必要诊断字段采用稳定脱敏值。
  - 保留事件结构版本，便于比较 OpenCode 事件形状变化。

- [ ] **建立 title 独立质量指标**
  - 分别统计 `title_response_end`、`title_no_body`、`title_clone_failed`、
    `title_read_failed` 和 `title_timeout`。
  - title 的失败不直接污染 primary 模型请求健康率。
  - 查询输出 title 完成率、失败原因分布和响应体可观测率。

- [ ] **定期检查长期运行资源开销**
  - 观察内存状态、数据库大小、WAL 大小、写入耗时和锁等待。
  - 增加长时间运行或大数据量下的基准测试。
  - 明确采集实例、事件快照和原始 step 数据的成本上限。

