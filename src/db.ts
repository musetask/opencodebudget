import { DatabaseSync, type SQLInputValue } from "node:sqlite";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";

export interface StepRow {
  id?: number;
  ts: number;
  session_id: string;
  agent: string;
  provider: string;
  model: string;
  kind: string;
  ttft_ms: number | null;
  total_ms: number | null;
  input_tokens: number | null;
  output_tokens: number | null;
  reasoning_tokens: number | null;
  cache_read: number | null;
  cache_write: number | null;
  context_chars: number | null;
  max_tokens: number | null;
  machine: string;
  project: string | null;
  status: string | null;
  capture_version?: number;
  quality?: string;
  completion_source?: string | null;
  collector_run_id?: string | null;
  token_quality?: string;
  message_id?: string | null;
  step_interval_ms?: number | null;
  model_ms?: number | null;
  /** session.step.started 的 started：重载后靠它算 model_ms。 */
  model_start_at?: number | null;
}

export interface UsageSnapshotRow {
  event_id?: string | null;
  collector_run_id?: string | null;
  session_id: string;
  created: number;
  input_tokens: number | null;
  output_tokens: number | null;
  reasoning_tokens: number | null;
  cache_read: number | null;
  cache_write: number | null;
}

export interface ToolRow {
  ts: number;
  session_id: string;
  agent: string;
  tool: string;
  call_id: string | null;
  duration_ms: number | null;
  status: string | null;
  input_chars: number | null;
  output_chars: number | null;
  machine: string;
  /** running/completed/incomplete 之外的来源：after_only、tool_timeout、collector_stopped 等。 */
  completion_source?: string | null;
  collector_run_id?: string | null;
}

export interface StepPrediction {
  id?: number;
  predicted_at: number;
  session_id: string;
  step_id?: number | null;
  message_id?: string | null;
  machine: string;
  agent: string;
  provider: string;
  model: string;
  kind: string;
  context_bucket?: string | null;
  history_n: number;
  prediction_source: string;
  confidence: "normal" | "low_confidence" | "unavailable";
  task_class?: string | null;
  task_score?: number | null;
  model_ms_p50?: number | null;
  model_ms_p90?: number | null;
  step_interval_ms_p50?: number | null;
  step_interval_ms_p90?: number | null;
  input_tokens_p50?: number | null;
  input_tokens_p90?: number | null;
  output_tokens_p50?: number | null;
  output_tokens_p90?: number | null;
  cache_read_p50?: number | null;
  cache_read_p90?: number | null;
}

export interface StepForecast {
  history_n: number;
  prediction_source: string;
  confidence: "normal" | "low_confidence" | "unavailable";
  model_ms_p50: number | null;
  model_ms_p90: number | null;
  step_interval_ms_p50: number | null;
  step_interval_ms_p90: number | null;
  input_tokens_p50: number | null;
  input_tokens_p90: number | null;
  output_tokens_p50: number | null;
  output_tokens_p90: number | null;
  cache_read_p50: number | null;
  cache_read_p90: number | null;
}

const SCHEMA = `
CREATE TABLE IF NOT EXISTS steps (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  ts INTEGER NOT NULL,
  session_id TEXT NOT NULL,
  agent TEXT NOT NULL,
  provider TEXT NOT NULL,
  model TEXT NOT NULL,
  kind TEXT NOT NULL,
  ttft_ms INTEGER,
  total_ms INTEGER,
  input_tokens INTEGER,
  output_tokens INTEGER,
  reasoning_tokens INTEGER,
  cache_read INTEGER,
  cache_write INTEGER,
  context_chars INTEGER,
  max_tokens INTEGER,
  machine TEXT NOT NULL,
  project TEXT,
  status TEXT,
  capture_version INTEGER NOT NULL DEFAULT 1,
  quality TEXT NOT NULL DEFAULT 'legacy',
  completion_source TEXT,
  model_start_at INTEGER
);
CREATE INDEX IF NOT EXISTS idx_steps_session ON steps(session_id, ts);
CREATE TABLE IF NOT EXISTS tool_calls (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  ts INTEGER NOT NULL,
  session_id TEXT NOT NULL,
  agent TEXT NOT NULL,
  tool TEXT NOT NULL,
  call_id TEXT,
  duration_ms INTEGER,
  status TEXT,
  input_chars INTEGER,
  output_chars INTEGER,
  machine TEXT NOT NULL,
  completion_source TEXT,
  collector_run_id TEXT
);
CREATE TABLE IF NOT EXISTS usage_snapshots (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  session_id TEXT NOT NULL,
  created INTEGER NOT NULL,
  input_tokens INTEGER,
  output_tokens INTEGER,
  reasoning_tokens INTEGER,
  cache_read INTEGER,
  cache_write INTEGER
);
CREATE INDEX IF NOT EXISTS idx_usage_snapshots_session ON usage_snapshots(session_id, created);
CREATE TABLE IF NOT EXISTS collector_runs (
  run_id TEXT PRIMARY KEY,
  machine TEXT NOT NULL,
  started_at INTEGER NOT NULL,
  heartbeat_at INTEGER NOT NULL,
  stopped_at INTEGER,
  stop_reason TEXT,
  duplicate_events INTEGER NOT NULL DEFAULT 0,
  out_of_order_events INTEGER NOT NULL DEFAULT 0
);
-- 事件形状样本按 type 全局只保留一行：旧表以 (type, collector_run_id) 为主键，
-- 每次热重载都会重新写一遍，长期把库撑大。形状变化时由 recordEventSample 覆盖。
CREATE TABLE IF NOT EXISTS event_shapes (
  type TEXT PRIMARY KEY,
  collector_run_id TEXT NOT NULL,
  first_seen_at INTEGER NOT NULL,
  last_seen_at INTEGER NOT NULL,
  sample TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS step_predictions (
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
CREATE INDEX IF NOT EXISTS idx_step_predictions_step ON step_predictions(step_id);
CREATE INDEX IF NOT EXISTS idx_step_predictions_ts ON step_predictions(predicted_at);
CREATE TABLE IF NOT EXISTS task_features (
  step_id INTEGER PRIMARY KEY,
  extracted_at INTEGER NOT NULL,
  task_class TEXT NOT NULL,
  task_score INTEGER NOT NULL,
  context_chars INTEGER,
  prior_steps INTEGER NOT NULL,
  prior_tool_calls INTEGER NOT NULL,
  prior_tool_ms INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_task_features_class ON task_features(task_class);
`;

/** 全局库路径：env > option > XDG_DATA_HOME > ~/.local/share。 */
export function resolveDbPath(optionPath?: string): string {
  if (process.env.OPENCODE_BUDGET_DB) return process.env.OPENCODE_BUDGET_DB;
  if (optionPath) return optionPath;
  const base =
    process.env.XDG_DATA_HOME ?? path.join(os.homedir(), ".local", "share");
  return path.join(base, "opencode-budget", "budget.db");
}

export type BudgetDb = {
  insertStep(row: StepRow): number;
  updateStepCompletion(
    id: number,
    patch: Pick<
      StepRow,
      | "total_ms"
      | "input_tokens"
      | "output_tokens"
      | "reasoning_tokens"
      | "cache_read"
      | "cache_write"
      | "status"
    > & {
      quality?: string;
      completion_source?: string | null;
      token_quality?: string;
      step_interval_ms?: number | null;
      model_ms?: number | null;
    },
  ): void;
  markStepIncomplete(id: number, source: string): void;
  /** 把 messageID 与真实 step 起点落到行上：重载后新实例只能靠这两个值找回该行。 */
  setStepStart(id: number, messageID: string, modelStartAt: number): void;
  /** 按 (session, messageID) 找回还需要精确收尾的行。 */
  findStepByMessage(
    sessionID: string,
    messageID: string,
  ): { id: number; ts: number; model_start_at: number | null } | null;
  /** 这条 message 是否已经关联到任意一行（多实例重复投递时用于去重认领）。 */
  hasStepMessage(sessionID: string, messageID: string): boolean;
  /** 这条 message 是否已经有精确结算行：重复的 step.ended 不再结算其他行。 */
  hasExactStep(sessionID: string, messageID: string): boolean;
  /** 没有本地 pending 时，按 session 找回最近一条无 messageID 的 streaming 主步骤。 */
  findStreamingStep(sessionID: string, kind: string, since: number): { id: number; ts: number } | null;
  insertTool(row: ToolRow): void;
  /** 工具开始：先落 running 行，after 缺失时也能被巡检回收。 */
  startTool(row: ToolRow): number;
  /** 工具结束：按 (session, call_id) 找最近的 running 行，用库里的 ts 算 duration。 */
  finishTool(patch: {
    session_id: string;
    call_id: string;
    machine: string;
    now: number;
    status: string;
    output_chars: number | null;
  }): boolean;
  /** 超过 maxAgeMs 仍 running 的工具标记为 incomplete，不伪造 duration_ms。 */
  reapTools(machine: string, now: number, maxAgeMs: number, source: string): number;
  /** session 是否还有 maxAgeMs 内开始的未结束工具（静默收尾用）。 */
  hasRunningTool(sessionID: string, since: number): boolean;
  insertUsageSnapshot(row: UsageSnapshotRow): "accepted" | "duplicate" | "out_of_order";
  startCollector(runId: string, machine: string, now: number): void;
  heartbeatCollector(runId: string, now: number): boolean;
  stopCollector(runId: string, now: number, reason?: string): void;
  reapCollectors(machine: string, now: number, leaseMs: number): void;
  getTokenQuality(sessionID: string, start: number, end: number): "missing" | "ambiguous";
  recordEventSample(collectorRunId: string, type: string, now: number, sample: string): void;
  /** 执行 WAL checkpoint；busy>0 表示有读者/写者占锁，checkpoint 不完整。 */
  checkpoint(mode?: "PASSIVE" | "TRUNCATE" | "FULL"): {
    busy: number;
    log: number;
    checkpointed: number;
  };
  updateStepExact(id: number, patch: {
    model_ms: number;
    step_interval_ms?: number | null;
    ttft_ms?: number | null;
    input_tokens: number | null;
    output_tokens: number | null;
    reasoning_tokens: number | null;
    cache_read: number | null;
    cache_write: number | null;
    message_id: string;
  }): boolean;
  predictStep(input: Omit<StepPrediction, "id" | "predicted_at" | "step_id"> & { predicted_at: number; step_id?: number | null }): number;
  linkPrediction(id: number, stepID: number, messageID?: string | null): void;
  forecastStep(input: { machine: string; agent: string; provider: string; model: string; kind: string; contextChars: number | null }): StepForecast;
  recordTaskFeatures(stepID: number, sessionID: string, contextChars: number | null, agent: string, now: number): { task_class: string; task_score: number };
  close(): void;
};

export function openDb(dbPath: string): BudgetDb {
  if (dbPath !== ":memory:") {
    fs.mkdirSync(path.dirname(dbPath), { recursive: true });
  }
  const db = new DatabaseSync(dbPath);
  db.exec("PRAGMA busy_timeout = 1000;");
  db.exec("PRAGMA journal_mode = WAL;");
  db.exec(SCHEMA);
  // 先检查列，真正的迁移失败必须抛出，不能当作“列已存在”吞掉。
  for (const [table, columns] of Object.entries({
    steps: {
      reasoning_tokens: "INTEGER",
      capture_version: "INTEGER NOT NULL DEFAULT 1",
      quality: "TEXT NOT NULL DEFAULT 'legacy'",
      completion_source: "TEXT",
      collector_run_id: "TEXT",
      token_quality: "TEXT NOT NULL DEFAULT 'legacy'",
      message_id: "TEXT",
      step_interval_ms: "INTEGER",
      model_ms: "INTEGER",
      model_start_at: "INTEGER",
    },
    usage_snapshots: { event_id: "TEXT", collector_run_id: "TEXT" },
    tool_calls: { completion_source: "TEXT", collector_run_id: "TEXT" },
    collector_runs: { stop_reason: "TEXT" },
    step_predictions: { task_class: "TEXT", task_score: "INTEGER" },
  })) {
    const existing = new Set(db.prepare(`PRAGMA table_info(${table})`).all().map(r => r.name));
    for (const [column, definition] of Object.entries(columns)) {
      if (!existing.has(column)) db.exec(`ALTER TABLE ${table} ADD COLUMN ${column} ${definition}`);
    }
  }
  db.exec(`CREATE UNIQUE INDEX IF NOT EXISTS idx_usage_event ON usage_snapshots(event_id);
    CREATE INDEX IF NOT EXISTS idx_steps_collector ON steps(collector_run_id, status);
    -- 时间窗查询用 ts；按 message 认领用 (session_id, message_id)。
    CREATE INDEX IF NOT EXISTS idx_steps_ts ON steps(ts);
    CREATE INDEX IF NOT EXISTS idx_steps_message ON steps(session_id, message_id);
    CREATE INDEX IF NOT EXISTS idx_tool_calls_ts ON tool_calls(ts);
    -- 工具超时巡检只关心 running 行；其余状态不进索引热路径。
    CREATE INDEX IF NOT EXISTS idx_tool_calls_status ON tool_calls(status, ts);
    -- 旧索引只服务 session 过滤，但查询层不按 session 查；换成 ts 索引省空间。
    DROP INDEX IF EXISTS idx_tools_session;`);

  // 旧 event_samples 每个 collector run 写一遍，迁移成全局按 type 一行。
  const hasOldSamples = db
    .prepare("SELECT 1 FROM sqlite_master WHERE type='table' AND name='event_samples'")
    .get();
  if (hasOldSamples) {
    const rows = db
      .prepare(
        `SELECT type, collector_run_id, first_seen_at, sample
         FROM event_samples ORDER BY first_seen_at ASC`,
      )
      .all();
    if (rows.length > 0) {
      const migrate = db.prepare(`INSERT INTO event_shapes
        (type, collector_run_id, first_seen_at, last_seen_at, sample)
        VALUES (?, ?, ?, ?, ?)
        ON CONFLICT(type) DO UPDATE SET last_seen_at=excluded.last_seen_at,
          sample=CASE WHEN event_shapes.sample=excluded.sample
            THEN event_shapes.sample ELSE excluded.sample END`);
      for (const row of rows) {
        migrate.run(
          row.type,
          row.collector_run_id,
          Number(row.first_seen_at),
          Number(row.first_seen_at),
          row.sample,
        );
      }
    }
    db.exec("DROP TABLE event_samples");
    // 一次性回收旧表占用的页面；失败只影响磁盘占用，不影响记录。
    if (dbPath !== ":memory:") {
      try {
        db.exec("VACUUM");
      } catch {
        /* 其他连接持有事务时跳过，页面会在后续写入中复用。 */
      }
    }
  }

  const insertStepStmt = db.prepare(`
    INSERT INTO steps (ts, session_id, agent, provider, model, kind, ttft_ms, total_ms,
      input_tokens, output_tokens, reasoning_tokens, cache_read, cache_write, context_chars, max_tokens,
      machine, project, status, capture_version, quality, completion_source, collector_run_id, token_quality,
      step_interval_ms, model_ms, message_id, model_start_at)
    VALUES (@ts, @session_id, @agent, @provider, @model, @kind, @ttft_ms, @total_ms,
      @input_tokens, @output_tokens, @reasoning_tokens, @cache_read, @cache_write, @context_chars, @max_tokens,
      @machine, @project, @status, @capture_version, @quality, @completion_source, @collector_run_id, @token_quality,
      @step_interval_ms, @model_ms, @message_id, @model_start_at)
  `);
  const updateStepStmt = db.prepare(`
    UPDATE steps SET total_ms = @total_ms, input_tokens = @input_tokens,
      output_tokens = @output_tokens, reasoning_tokens = @reasoning_tokens,
      cache_read = @cache_read,
      cache_write = @cache_write, status = @status, quality = @quality,
      completion_source = @completion_source, token_quality = @token_quality,
      step_interval_ms = @step_interval_ms, model_ms = @model_ms
    WHERE id = @id AND status = 'streaming'
      AND (collector_run_id IS NULL OR collector_run_id IN (
        SELECT run_id FROM collector_runs WHERE stopped_at IS NULL
      ))
  `);
  const incompleteStepStmt = db.prepare(`
    UPDATE steps SET status = 'incomplete', quality = 'incomplete',
      completion_source = @completion_source WHERE id = @id AND status = 'streaming'
  `);
  const insertToolStmt = db.prepare(`
    INSERT INTO tool_calls (ts, session_id, agent, tool, call_id, duration_ms, status,
      input_chars, output_chars, machine, completion_source, collector_run_id)
    VALUES (@ts, @session_id, @agent, @tool, @call_id, @duration_ms, @status,
      @input_chars, @output_chars, @machine, @completion_source, @collector_run_id)
  `);
  const insertUsageSnapshotStmt = db.prepare(`
    INSERT INTO usage_snapshots
      (session_id, created, input_tokens, output_tokens, reasoning_tokens, cache_read, cache_write, event_id, collector_run_id)
    VALUES (@session_id, @created, @input_tokens, @output_tokens, @reasoning_tokens, @cache_read, @cache_write, @event_id, @collector_run_id)
    ON CONFLICT(event_id) DO NOTHING
  `);
  const transaction = <T>(fn: () => T): T => {
    db.exec("BEGIN IMMEDIATE");
    try {
      const result = fn();
      db.exec("COMMIT");
      return result;
    } catch (err) {
      db.exec("ROLLBACK");
      throw err;
    }
  };

  return {
    insertStep(row: StepRow): number {
      if (row.collector_run_id && !db.prepare(
        "SELECT 1 FROM collector_runs WHERE run_id=? AND stopped_at IS NULL",
      ).get(row.collector_run_id)) {
        throw new Error("collector is stopped");
      }
      const params: Record<string, SQLInputValue> = {
        ts: row.ts,
        session_id: row.session_id,
        agent: row.agent,
        provider: row.provider,
        model: row.model,
        kind: row.kind,
        ttft_ms: row.ttft_ms,
        total_ms: row.total_ms,
        input_tokens: row.input_tokens,
        output_tokens: row.output_tokens,
        reasoning_tokens: row.reasoning_tokens,
        cache_read: row.cache_read,
        cache_write: row.cache_write,
        context_chars: row.context_chars,
        max_tokens: row.max_tokens,
        machine: row.machine,
        project: row.project,
        status: row.status,
        capture_version: row.capture_version ?? 1,
        quality: row.quality ?? "legacy",
        completion_source: row.completion_source ?? null,
        collector_run_id: row.collector_run_id ?? null,
        token_quality: row.token_quality ?? "legacy",
        message_id: row.message_id ?? null,
        step_interval_ms: row.step_interval_ms ?? null,
        model_ms: row.model_ms ?? null,
        model_start_at: row.model_start_at ?? null,
      };
      const r = insertStepStmt.run(params);
      return Number(r.lastInsertRowid);
    },
    updateStepCompletion(id, patch): void {
      updateStepStmt.run({
        total_ms: patch.total_ms,
        input_tokens: patch.input_tokens,
        output_tokens: patch.output_tokens,
        reasoning_tokens: patch.reasoning_tokens,
        cache_read: patch.cache_read,
        cache_write: patch.cache_write,
        status: patch.status,
        quality: patch.quality ?? "bounded",
        completion_source: patch.completion_source ?? null,
        token_quality: patch.token_quality ?? "legacy",
        step_interval_ms: patch.step_interval_ms ?? null,
        model_ms: patch.model_ms ?? null,
        id,
      });
    },
    markStepIncomplete(id, source): void {
      incompleteStepStmt.run({ completion_source: source, id });
    },
    setStepStart(id, messageID, modelStartAt) {
      // 行可能已被重载回收（incomplete/collector_stopped），关联仍要能落上去。
      db.prepare(`UPDATE steps SET message_id=?, model_start_at=?
        WHERE id=? AND status IN ('streaming','incomplete')`).run(messageID, modelStartAt, id);
    },
    findStepByMessage(sessionID, messageID) {
      const row = db.prepare(`SELECT id, ts, model_start_at FROM steps
        WHERE session_id=? AND message_id=? AND capture_version>=3
          AND (status='streaming'
            OR (status='completed' AND quality='bounded')
            OR (status='incomplete' AND completion_source='collector_stopped'))
        ORDER BY id DESC LIMIT 1`).get(sessionID, messageID);
      return row ? { id: Number(row.id), ts: Number(row.ts), model_start_at: row.model_start_at == null ? null : Number(row.model_start_at) } : null;
    },
    hasStepMessage(sessionID, messageID) {
      return !!db.prepare(`SELECT 1 FROM steps
        WHERE session_id=? AND message_id=? AND capture_version>=3 LIMIT 1`).get(sessionID, messageID);
    },
    hasExactStep(sessionID, messageID) {
      return !!db.prepare(`SELECT 1 FROM steps
        WHERE session_id=? AND message_id=? AND quality='exact' LIMIT 1`).get(sessionID, messageID);
    },
    findStreamingStep(sessionID, kind, since) {
      // 只认还没关联 message 的行；已被重载回收的行同样可以接管。
      const row = db.prepare(`SELECT id, ts FROM steps
        WHERE session_id=? AND kind=? AND capture_version>=3
          AND message_id IS NULL AND ts>=?
          AND (status='streaming'
            OR (status='incomplete' AND completion_source='collector_stopped'))
        ORDER BY id DESC LIMIT 1`).get(sessionID, kind, since);
      return row ? { id: Number(row.id), ts: Number(row.ts) } : null;
    },
    insertTool(row: ToolRow): void {
      insertToolStmt.run({
        ts: row.ts,
        session_id: row.session_id,
        agent: row.agent,
        tool: row.tool,
        call_id: row.call_id,
        duration_ms: row.duration_ms,
        status: row.status,
        input_chars: row.input_chars,
        output_chars: row.output_chars,
        machine: row.machine,
        completion_source: row.completion_source ?? null,
        collector_run_id: row.collector_run_id ?? null,
      });
    },
    startTool(row: ToolRow): number {
      const r = insertToolStmt.run({
        ts: row.ts,
        session_id: row.session_id,
        agent: row.agent,
        tool: row.tool,
        call_id: row.call_id,
        duration_ms: null,
        status: "running",
        input_chars: row.input_chars,
        output_chars: null,
        machine: row.machine,
        completion_source: null,
        collector_run_id: row.collector_run_id ?? null,
      });
      return Number(r.lastInsertRowid);
    },
    finishTool({ session_id, call_id, machine, now, status, output_chars }) {
      // running，或已被巡检/重载标记 incomplete 的行：晚到的 after 仍然能补全。
      // 这不是伪造耗时——起点取库里的 ts，结束取真实 after 时刻。
      const row = db.prepare(`SELECT id, ts FROM tool_calls
        WHERE session_id=? AND call_id=? AND machine=?
          AND (status='running'
            OR (status='incomplete'
              AND completion_source IN ('collector_stopped','tool_timeout')))
        ORDER BY id DESC LIMIT 1`).get(session_id, call_id, machine);
      if (!row) return false;
      // 用库里的 ts 算耗时，实例重载后 after 晚到也能得到真实起点。
      db.prepare(`UPDATE tool_calls SET duration_ms=?, status=?, output_chars=?,
        completion_source='after' WHERE id=?`).run(
        Math.max(0, now - Number(row.ts)), status, output_chars, row.id,
      );
      return true;
    },
    reapTools(machine, now, maxAgeMs, source) {
      const cutoff = now - maxAgeMs;
      return Number(db.prepare(`UPDATE tool_calls SET status='incomplete', completion_source=?
        WHERE machine=? AND status='running' AND ts<=?`).run(source, machine, cutoff).changes);
    },
    hasRunningTool(sessionID, since) {
      return !!db.prepare(`SELECT 1 FROM tool_calls
        WHERE session_id=? AND status='running' AND ts>=? LIMIT 1`).get(sessionID, since);
    },
    insertUsageSnapshot(row) {
      return transaction(() => {
        const latest = db.prepare("SELECT MAX(created) created FROM usage_snapshots WHERE session_id = ?").get(row.session_id);
        const inserted = insertUsageSnapshotStmt.run({
          session_id: row.session_id,
          created: row.created,
          input_tokens: row.input_tokens,
          output_tokens: row.output_tokens,
          reasoning_tokens: row.reasoning_tokens,
          cache_read: row.cache_read,
          cache_write: row.cache_write,
          event_id: row.event_id ?? null,
          collector_run_id: row.collector_run_id ?? null,
        });
        const result = inserted.changes === 0 ? "duplicate"
          : typeof latest?.created === "number" && row.created <= latest.created ? "out_of_order" : "accepted";
        if (row.collector_run_id && result !== "accepted") {
          const column = result === "duplicate" ? "duplicate_events" : "out_of_order_events";
          db.prepare(`UPDATE collector_runs SET ${column} = ${column} + 1 WHERE run_id = ?`).run(row.collector_run_id);
        }
        return result;
      });
    },
    startCollector(runId, machine, now) {
      db.prepare("INSERT INTO collector_runs(run_id,machine,started_at,heartbeat_at) VALUES (?,?,?,?)").run(runId,machine,now,now);
    },
    heartbeatCollector(runId, now) {
      return db.prepare("UPDATE collector_runs SET heartbeat_at = ? WHERE run_id = ? AND stopped_at IS NULL").run(now,runId).changes > 0;
    },
    stopCollector(runId, now, reason = "unknown") {
      transaction(() => {
        // 只有第一次停止写入原因：重载收尾和事件流结束可能都调用，先到者为准。
        db.prepare(`UPDATE collector_runs SET stopped_at=?, stop_reason=?
          WHERE run_id=? AND stopped_at IS NULL`).run(now, reason, runId);
        db.prepare(`UPDATE steps SET status='incomplete', quality='incomplete', completion_source='collector_stopped'
          WHERE collector_run_id=? AND status='streaming'`).run(runId);
        db.prepare(`UPDATE tool_calls SET status='incomplete', completion_source='collector_stopped'
          WHERE collector_run_id=? AND status='running'`).run(runId);
      });
    },
    reapCollectors(machine, now, leaseMs) {
      transaction(() => {
        db.prepare(`UPDATE collector_runs SET stopped_at=?, stop_reason='lease_expired'
          WHERE machine=? AND stopped_at IS NULL AND heartbeat_at<?`).run(now,machine,now-leaseMs);
        db.prepare(`UPDATE steps SET status='incomplete',quality='incomplete',completion_source='collector_stopped'
          WHERE status='streaming' AND collector_run_id IN (SELECT run_id FROM collector_runs WHERE machine=? AND stopped_at IS NOT NULL)`).run(machine);
        db.prepare(`UPDATE tool_calls SET status='incomplete', completion_source='collector_stopped'
          WHERE status='running' AND collector_run_id IN (SELECT run_id FROM collector_runs WHERE machine=? AND stopped_at IS NOT NULL)`).run(machine);
        // 旧 V2 无实例身份，只回收本机、超过租约的悬挂行；V1 历史保持原样。
        db.prepare(`UPDATE steps SET status='incomplete',quality='incomplete',completion_source='collector_untracked'
          WHERE machine=? AND capture_version>=2 AND collector_run_id IS NULL AND status='streaming' AND ts<?`).run(machine,now-leaseMs);
      });
    },
    getTokenQuality(sessionID, start, end) {
      const found = db.prepare(`SELECT 1 FROM usage_snapshots WHERE session_id=? AND created>=? AND created<=?
        AND (input_tokens IS NOT NULL OR output_tokens IS NOT NULL OR reasoning_tokens IS NOT NULL OR cache_read IS NOT NULL OR cache_write IS NOT NULL) LIMIT 1`).get(sessionID,start,end);
      return found ? "ambiguous" : "missing";
    },
    recordEventSample(collectorRunId, type, now, sample) {
      // 每种事件全局只留一行：多个实例/多次重载不会各写一份；形状变化时覆盖旧样本。
      db.prepare(`INSERT INTO event_shapes (type, collector_run_id, first_seen_at, last_seen_at, sample)
        VALUES (?, ?, ?, ?, ?)
        ON CONFLICT(type) DO UPDATE SET
          last_seen_at=excluded.last_seen_at,
          sample=CASE WHEN event_shapes.sample=excluded.sample
            THEN event_shapes.sample ELSE excluded.sample END`).run(
        type, collectorRunId, now, now, sample,
      );
    },
    checkpoint(mode = "PASSIVE") {
      // PRAGMA 不接受参数绑定，mode 只可能是内部枚举，不含外部输入。
      const row = db
        .prepare(`PRAGMA wal_checkpoint(${mode})`)
        .get() as { busy?: number; log?: number; checkpointed?: number } | undefined;
      return {
        busy: Number(row?.busy ?? 0),
        log: Number(row?.log ?? 0),
        checkpointed: Number(row?.checkpointed ?? 0),
      };
    },
  updateStepExact(id, patch) {
      const result = db.prepare(`UPDATE steps SET model_ms=@model_ms,
        step_interval_ms=COALESCE(@step_interval_ms, step_interval_ms),
        ttft_ms=COALESCE(@ttft_ms, ttft_ms), total_ms=@model_ms,
        input_tokens=@input_tokens, output_tokens=@output_tokens,
        reasoning_tokens=@reasoning_tokens, cache_read=@cache_read,
        cache_write=@cache_write, status='completed', quality='exact',
        completion_source='session_step_ended', token_quality='message',
        message_id=@message_id
        WHERE id=@id AND capture_version>=3
          AND ((status IN ('streaming','completed') AND quality IN ('pending','bounded'))
            -- 实例重载/退出会把在途行标成 collector_stopped；带 messageID 的精确
            -- 事件仍然可以补全它，其他完成信号不行。
            OR (status='incomplete' AND completion_source='collector_stopped'))`).run({ ...patch, id });
      return result.changes > 0;
    },
    predictStep(row) {
      const result = db.prepare(`INSERT INTO step_predictions
        (predicted_at,session_id,step_id,message_id,machine,agent,provider,model,kind,context_bucket,
         history_n,prediction_source,confidence,task_class,task_score,model_ms_p50,model_ms_p90,step_interval_ms_p50,
         step_interval_ms_p90,input_tokens_p50,input_tokens_p90,output_tokens_p50,output_tokens_p90,
         cache_read_p50,cache_read_p90)
        VALUES (@predicted_at,@session_id,@step_id,@message_id,@machine,@agent,@provider,@model,@kind,@context_bucket,
         @history_n,@prediction_source,@confidence,@task_class,@task_score,@model_ms_p50,@model_ms_p90,@step_interval_ms_p50,
         @step_interval_ms_p90,@input_tokens_p50,@input_tokens_p90,@output_tokens_p50,@output_tokens_p90,
         @cache_read_p50,@cache_read_p90)`).run({
        predicted_at: row.predicted_at, session_id: row.session_id, step_id: row.step_id ?? null,
        message_id: row.message_id ?? null, machine: row.machine, agent: row.agent,
        provider: row.provider, model: row.model, kind: row.kind, context_bucket: row.context_bucket ?? null,
        history_n: row.history_n, prediction_source: row.prediction_source, confidence: row.confidence,
        task_class: row.task_class ?? null, task_score: row.task_score ?? null,
        model_ms_p50: row.model_ms_p50 ?? null, model_ms_p90: row.model_ms_p90 ?? null,
        step_interval_ms_p50: row.step_interval_ms_p50 ?? null, step_interval_ms_p90: row.step_interval_ms_p90 ?? null,
        input_tokens_p50: row.input_tokens_p50 ?? null, input_tokens_p90: row.input_tokens_p90 ?? null,
        output_tokens_p50: row.output_tokens_p50 ?? null, output_tokens_p90: row.output_tokens_p90 ?? null,
        cache_read_p50: row.cache_read_p50 ?? null, cache_read_p90: row.cache_read_p90 ?? null,
      });
      return Number(result.lastInsertRowid);
    },
    linkPrediction(id, stepID, messageID = null) {
      db.prepare("UPDATE step_predictions SET step_id=?, message_id=COALESCE(?,message_id) WHERE id=?")
        .run(stepID, messageID, id);
    },
    forecastStep(input) {
      const bucket = input.contextChars == null ? null : input.contextChars < 30000 ? "s" : input.contextChars <= 120000 ? "m" : "l";
      const tiers: Array<{ source: string; where: string; args: unknown[] }> = [
        { source: "machine_agent_model_kind_context", where: "machine=? AND agent=? AND model=? AND kind=? AND context_chars " + (bucket === "s" ? "< 30000" : bucket === "m" ? "BETWEEN 30000 AND 120000" : bucket === "l" ? "> 120000" : "IS NULL"), args: [input.machine, input.agent, input.model, input.kind] },
        { source: "machine_agent_model_kind", where: "machine=? AND agent=? AND model=? AND kind=?", args: [input.machine, input.agent, input.model, input.kind] },
        { source: "machine_agent_model", where: "machine=? AND agent=? AND model=?", args: [input.machine, input.agent, input.model] },
        { source: "machine_model_kind_context", where: "machine=? AND model=? AND kind=? AND context_chars " + (bucket === "s" ? "< 30000" : bucket === "m" ? "BETWEEN 30000 AND 120000" : bucket === "l" ? "> 120000" : "IS NULL"), args: [input.machine, input.model, input.kind] },
        { source: "machine_model_kind", where: "machine=? AND model=? AND kind=?", args: [input.machine, input.model, input.kind] },
        { source: "machine_model", where: "machine=? AND model=?", args: [input.machine, input.model] },
      ];
      const percentile = (values: number[], q: number) => {
        values.sort((a, b) => a - b);
        if (!values.length) return null;
        return values[Math.min(values.length - 1, Math.max(0, Math.ceil(q * values.length) - 1))];
      };
      for (const tier of tiers) {
        const rows = db.prepare(`SELECT model_ms, step_interval_ms, input_tokens, output_tokens, cache_read
          FROM steps WHERE capture_version>=3 AND status='completed' AND quality IN ('exact','bounded')
          AND ${tier.where} ORDER BY ts DESC LIMIT 1000`).all(...tier.args as SQLInputValue[]) as Array<Record<string, unknown>>;
        if (rows.length < 3) continue;
        const nums = (field: string, valid: (r: Record<string, unknown>) => boolean = () => true) =>
          rows.filter(valid).map(r => Number(r[field])).filter(Number.isFinite);
        const model = nums("model_ms", r => r.model_ms != null);
        const interval = nums("step_interval_ms", r => r.step_interval_ms != null);
        const trusted = (r: Record<string, unknown>) => r.input_tokens != null && r.output_tokens != null;
        const ins = nums("input_tokens", trusted), outs = nums("output_tokens", trusted);
        const caches = nums("cache_read", r => trusted(r) && r.cache_read != null);
        const p = (a: number[], q: number) => percentile(a, q);
        return {
          history_n: rows.length, prediction_source: tier.source,
          confidence: rows.length >= 10 ? "normal" : "low_confidence",
          model_ms_p50: p(model, .5), model_ms_p90: p(model, .9),
          step_interval_ms_p50: p(interval, .5), step_interval_ms_p90: p(interval, .9),
          input_tokens_p50: p(ins, .5), input_tokens_p90: p(ins, .9),
          output_tokens_p50: p(outs, .5), output_tokens_p90: p(outs, .9),
          cache_read_p50: p(caches, .5), cache_read_p90: p(caches, .9),
        };
      }
      return { history_n: 0, prediction_source: "unavailable", confidence: "unavailable",
        model_ms_p50: null, model_ms_p90: null, step_interval_ms_p50: null, step_interval_ms_p90: null,
        input_tokens_p50: null, input_tokens_p90: null, output_tokens_p50: null, output_tokens_p90: null,
        cache_read_p50: null, cache_read_p90: null };
    },
    recordTaskFeatures(stepID, sessionID, contextChars, agent, now) {
      const priorSteps = Number(db.prepare("SELECT COUNT(*) n FROM steps WHERE session_id=? AND id<?").get(sessionID, stepID)?.n ?? 0);
      const priorTools = Number(db.prepare("SELECT COUNT(*) n FROM tool_calls WHERE session_id=? AND ts<=?").get(sessionID, now)?.n ?? 0);
      const priorToolMs = Number(db.prepare("SELECT COALESCE(SUM(duration_ms),0) n FROM tool_calls WHERE session_id=? AND ts<=? AND duration_ms IS NOT NULL").get(sessionID, now)?.n ?? 0);
      const contextScore = contextChars == null ? 0 : contextChars <= 30000 ? 0 : contextChars <= 120000 ? 1 : 2;
      const score = contextScore + Math.min(2, Math.floor(priorSteps / 5)) + (priorTools >= 3 ? 1 : 0) + (priorToolMs >= 30000 ? 1 : 0);
      const taskClass = score <= 1 ? "simple" : score <= 3 ? "moderate" : "complex";
      db.prepare(`INSERT OR REPLACE INTO task_features
        (step_id,extracted_at,task_class,task_score,context_chars,prior_steps,prior_tool_calls,prior_tool_ms)
        VALUES (?,?,?,?,?,?,?,?)`).run(stepID, now, taskClass, score, contextChars, priorSteps, priorTools, priorToolMs);
      return { task_class: taskClass, task_score: score };
    },
    close(): void {
      // 正常卸载时尽量把 WAL 收回主库，避免每次重启都留下增长的 -wal。
      try {
        this.checkpoint("TRUNCATE");
      } catch {
        // 关闭路径不因 checkpoint 失败而阻塞。
      }
      db.close();
    },
  };
}
