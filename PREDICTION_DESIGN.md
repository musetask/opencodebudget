# Step 预测与实际对比（第一版设计）

任务级的“K 个同类案例 + 1 个待预测任务”另见[任务预测设计](TASK_PREDICTION_DESIGN.md)。

本文档定义第一版的**被动预测**：不打断、不改变模型策略，只在每个 step 开始时根据历史账本生成预测，在 step 结束后记录实际值，并为后续观察和预测方法改进保留可审计数据。

## 目标与边界

第一版的目标是回答两个问题：

1. 在 step 开始时，历史数据能否给出有用的耗时和 token 档位？
2. 预测和实际偏差是否稳定，应该如何改进分组和统计方法？

第一版**不做**：

- 自动打断或取消请求；
- 根据预测改变模型、工具或执行策略；
- 把整个 session 作为唯一预测对象；
- 用 session 累计 token 快照差分猜测单步 token；
- 用复杂回归、EWMA 或肥尾模型替换现有 p50/p90 统计。

## 预测对象：step 为主，session 为汇总

每个模型 step 独立预测。session 不单独产生一个“最终总时长预测”，只把已经产生的 step 预测和实际值做累计：

```text
session_predicted_model_ms = sum(step.predicted_model_ms_p50)
session_actual_model_ms = sum(completed step.model_ms)
```

session 汇总必须标明它是“截至当前已知 step 的累计”，不能解释为整个 session 的剩余时间或最终总时长。未完成、缺少实际值或 token 质量不可信的 step 单独计数，不填 0。

## 预测时机

在真正建立 step 时生成预测：

- `primary`：`context` hook 创建 pending step 时预测；
- `session.step.started`：若此前没有预测记录，则补建或关联预测；
- `title`：第一版可先记录实际响应耗时，不强行纳入模型 step 预测；
- 重试：每个实际尝试独立预测，不能因为同一个 `message_id` 的查询去重而丢掉预测轨迹。

预测必须是当时可见信息的函数，不能读取该 step 结束后才产生的字段。

## 预测输入与分组

第一版沿用现有账本字段和查询口径：

- `machine`；
- `agent` / task；
- `provider`；
- `model`；
- `kind`；
- `context_chars` 对应的 context bucket：`s`、`m`、`l`；
- 历史样本的质量和 token 质量。

此外，第一版现在会在 Go/数据库侧准备可复用的任务特征。任务特征不依赖模型主动
标注，也不阻塞插件事件处理；它从 step 建立时已经可见的信号计算：上下文规模、
当前 session 已有 step 数、已发生工具调用数和已完成工具耗时。结果写入
`task_features`，并快照到 `step_predictions.task_class/task_score`。

当前是可解释的启发式分类：`simple`、`moderate`、`complex`。它不是最终的任务理解
模型，目的是先把“简单/复杂”纳入预测分组并积累可验证特征；后续可在 Go 查询层替换
分类器而不改变记录层的原始账本。

优先使用最细分组：

1. 同机器、同 agent、同模型、同 kind、同 context bucket；
2. 同机器、同 agent、同模型、同 kind；
3. 同机器、同 agent、同模型；
4. 回退到不区分 agent 的同机器模型分组；
5. 没有足够样本时显示 unavailable，但仍记录原因。

任务分类应作为独立维度参与后续查询和比较：`agent + task_class + kind + prediction_source`。

建议样本阈值：

- `n < 3`：不输出数值预测，`unavailable`；
- `3 <= n < 10`：允许输出，但标记 `low_confidence`；
- `n >= 10`：正常输出 p50/p90。

回退时必须记录最终实际采用的分组和样本数，不能只记录请求的目标分组。

## 预测指标

耗时保持和现有记录层相同的两个口径：

- `model_ms`：模型生成耗时，只使用 `quality=exact` 的实际值；
- `step_interval_ms`：从 context 到 step 边界的间隔，可能包含工具调用和权限等待。

第一版的预测字段：

- `predicted_model_ms_p50` / `predicted_model_ms_p90`；
- `predicted_step_interval_ms_p50` / `predicted_step_interval_ms_p90`；
- `predicted_input_tokens_p50` / `predicted_input_tokens_p90`；
- `predicted_output_tokens_p50` / `predicted_output_tokens_p90`；
- `predicted_cache_read_p50` / `predicted_cache_read_p90`。

实际值直接复用 `steps`：

- `model_ms`、`step_interval_ms`、`ttft_ms`；
- `input_tokens`、`output_tokens`、`cache_read`；
- `quality`、`token_quality`、`completion_source`。

只有 `token_quality IN ('message', 'snapshot_delta')` 的 token 和 cache 值可以进入预测误差统计。`missing`、`ambiguous`、`legacy` 必须保留为空，并计入缺失覆盖率，而不是当作零。

## 建议的数据表

预测记录使用独立的 append-only 表，不把预测字段直接塞进 `steps`：

```sql
step_predictions (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  predicted_at INTEGER NOT NULL,

  session_id TEXT NOT NULL,
  step_id INTEGER,
  message_id TEXT,

  machine TEXT NOT NULL,
  agent TEXT NOT NULL,
  provider TEXT NOT NULL,
  model TEXT NOT NULL,
  kind TEXT NOT NULL,
  context_bucket TEXT,

  history_n INTEGER NOT NULL,
  prediction_source TEXT NOT NULL,
  confidence TEXT NOT NULL,

  model_ms_p50 INTEGER,
  model_ms_p90 INTEGER,
  step_interval_ms_p50 INTEGER,
  step_interval_ms_p90 INTEGER,
  input_tokens_p50 INTEGER,
  input_tokens_p90 INTEGER,
  output_tokens_p50 INTEGER,
  output_tokens_p90 INTEGER,
  cache_read_p50 INTEGER,
  cache_read_p90 INTEGER
);
```

`prediction_source` 记录实际采用的分组，例如 `machine_model_kind_context`、`machine_model_kind`、`machine_model` 或 `unavailable`。`confidence` 至少包含 `normal`、`low_confidence`、`unavailable`。

预测和实际的关联优先级：

1. `step_id`；
2. `(session_id, message_id)`；
3. 没有 message ID 时使用受限的 `session_id + kind + 时间窗口`，不得扩大窗口去猜错关联。

如果 step 在插件热重载后由新实例完成，关联仍应依赖数据库中的 step/message 关系，而不能只依赖旧实例的内存状态。

## 查询与误差口径

第一版查询至少需要支持：

- 查看每个 step 的预测、实际、质量和关联状态；
- 按 day/hour、model、kind、context bucket、machine 分组；
- 统计预测样本数、实际可比较样本数和缺失覆盖率；
- 统计实际落在 p50/p90 区间内的比例；
- 统计 p50 预测的误差分布和方向性偏差。

推荐的基础指标：

```text
absolute_error = actual - predicted_p50
relative_error = (actual - predicted_p50) / predicted_p50
within_p90 = actual <= predicted_p90
```

当预测值或实际值为空、实际质量不符合口径、step 被标记为 suspect，不能进入对应的误差分母；必须显示被排除的原因和数量。`p90` 是上界参考，不把超出 p90 自动判为系统故障。

## 下一次观察目标

下一轮观察不再只看采集健康，而是专门对比预测与实际，并评估预测方法：

### 数据完整性

- 预测记录是否覆盖新建的 primary step；
- 热重载、重试和 session 结束时预测是否仍能关联到实际 step；
- unavailable、low-confidence 和 normal 的比例；
- 实际 `model_ms`、`step_interval_ms`、可信 token 的覆盖率；
- 是否产生预测记录但没有实际关联，或实际 step 没有预测记录。

### 预测效果

- model_ms 的 p50 预测绝对误差和相对误差；
- step_interval_ms 的 p50 预测绝对误差和相对误差；
- 实际落在预测 p50/p90 档位内的比例；
- build 与 explore 是否需要不同分组；
- 不同 model、context bucket、机器之间是否存在系统性偏差；
- 预测是否持续低估长尾，尤其关注 p90 之外的样本。

### 方法改进决策

根据观察结果决定是否：

1. 调整最小样本阈值；
2. 调整分组优先级或 context bucket 边界；
3. 给 build、explore 或其他 kind 使用独立的统计口径；
4. 对 p50/p90 使用更稳健的分位数或增加长尾指标；
5. 增加 session 累计视图，但仍不做 session 最终时长预测；
6. 继续保持简单分位数，还是引入更复杂的预测方法。

在完成至少一轮有足够样本的观察前，不启用打断、自动重估或策略切换。

## 实施顺序

1. 在 SQLite 增加 `step_predictions` 表和迁移测试；
2. 抽取可复用的历史分位数查询/预测函数；
3. 在 step 建立时写入预测快照；
4. 在 step 完成时通过 step/message 关联读取实际值；
5. 增加只读 CLI 查询和误差汇总；
6. 运行一段时间，按本节“下一次观察目标”形成报告；
7. 观察结果确认后，再决定第二版预测方法。
