# 插件后续优化 TODO

本清单承接第一优先级改动：title 失败原因、插件内存状态清理和查询时间窗口已经完成。

## 第二优先级：运行可靠性与诊断

- [ ] **补齐工具调用异常收尾**
  - 为只有 `execute.before`、没有 `execute.after` 的工具调用增加回收机制。
  - 超过合理阈值后标记为 `incomplete`，记录明确的
    `completion_source=tool_timeout`，不要伪造 `duration_ms`。
  - 统计并暴露 before/after 不匹配数量。

- [ ] **避免活跃工具触发 session 静默收尾**
  - `session_quiet` 检查时识别该 session 是否仍有未结束工具。
  - 有活跃工具时延长静默阈值，或暂缓该 session 的静默结算。
  - 覆盖长时间 shell、浏览器操作和权限等待场景的回归测试。

- [ ] **增加时间字段索引**
  - 为 `steps(ts)` 增加索引。
  - 为 `tool_calls(ts)` 增加索引。
  - 使用真实账本或测试数据确认 `--since/--until` 查询使用索引，避免全表扫描。

- [ ] **细分采集器停止原因**
  - 区分正常插件卸载、事件流结束、租约失效和数据库错误。
  - 为 `collector_runs` 增加可审计的停止原因字段。
  - 查询层按停止原因汇总，区分插件重载造成的 incomplete 和真正失联。

## 第三优先级：长期运行维护与数据治理

- [ ] **增加数据库保留策略**
  - 为 steps、tool_calls、usage_snapshots、event_samples 和 collector_runs 定义
    可配置的保留期限。
  - 默认只清理明确过期的数据，不回写、不修改历史质量字段。
  - 清理前提供 dry-run 或数量预览，避免误删账本。

- [ ] **制定 WAL checkpoint 策略**
  - 观察 WAL 文件增长、checkpoint 耗时和 SQLite 锁等待。
  - 在安全时机执行 checkpoint，避免影响插件主流程。
  - 对 checkpoint 失败只记录诊断信息，不阻塞事件处理。

- [ ] **进一步脱敏 event_samples**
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

