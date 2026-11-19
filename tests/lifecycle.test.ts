import { it } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { openDb, type StepRow } from "../src/db.ts";
import plugin from "../src/index.ts";

function fixture(t: { after(fn: () => void): void }) {
  const dir = mkdtempSync(join(process.cwd(), ".budget-test-"));
  const path = join(dir, "test.db");
  const db = openDb(path);
  const raw = new DatabaseSync(path);
  t.after(() => { raw.close(); db.close(); rmSync(dir, { recursive: true }); });
  return { db, raw, path };
}

function step(overrides: Partial<StepRow> = {}): StepRow {
  return {
    ts: 1000, session_id: "session", agent: "build", provider: "p", model: "m",
    kind: "primary", ttft_ms: 10, total_ms: null, input_tokens: null,
    output_tokens: null, reasoning_tokens: null, cache_read: null, cache_write: null,
    context_chars: 100, max_tokens: 1000, machine: "local", project: null,
    status: "streaming", capture_version: 3, quality: "pending", token_quality: "missing",
    ...overrides,
  };
}

it("心跳保护慢请求；停止或租约过期只回收对应实例，本机旧 V2 可回收", t => {
  const { db, raw } = fixture(t);
  db.startCollector("live", "local", 1000);
  db.startCollector("dead", "local", 1000);
  db.startCollector("remote", "other", 1000);
  const live = db.insertStep(step({ collector_run_id: "live" }));
  const dead = db.insertStep(step({ collector_run_id: "dead" }));
  const remote = db.insertStep(step({ collector_run_id: "remote", machine: "other" }));
  const legacy = db.insertStep(step({ capture_version: 1, quality: "legacy" }));
  const old = db.insertStep(step({ capture_version: 2 }));
  assert.equal(db.heartbeatCollector("live", 600000), true);
  db.reapCollectors("local", 600000, 300000);
  const state = (id: number) => raw.prepare("SELECT status,completion_source FROM steps WHERE id=?").get(id);
  assert.equal(state(live)?.status, "streaming");
  assert.equal(state(dead)?.completion_source, "collector_stopped");
  assert.equal(state(remote)?.status, "streaming");
  assert.equal(state(legacy)?.status, "streaming");
  assert.equal(state(old)?.completion_source, "collector_untracked");
  assert.equal(db.heartbeatCollector("dead", 600001), false);
  assert.throws(() => db.insertStep(step({ collector_run_id: "dead" })), /collector is stopped/);
  db.stopCollector("live", 600002);
  assert.equal(state(live)?.completion_source, "collector_stopped");
  db.updateStepCompletion(live, {
    total_ms: 20, input_tokens: null, output_tokens: null, reasoning_tokens: null,
    cache_read: null, cache_write: null, status: "completed", token_quality: "missing",
  });
  assert.equal(state(live)?.status, "incomplete", "已回收的行不能被晚到完成信号复活");
});

it("事件 ID 跨实例去重；乱序和同时间不同事件保留且计数，不把旧快照当最新", t => {
  const { db, raw, path } = fixture(t);
  const other = openDb(path);
  t.after(() => other.close());
  db.startCollector("a", "local", 0);
  other.startCollector("b", "local", 0);
  const snap = { event_id: "event-1", collector_run_id: "a", session_id: "s", created: 2000,
    input_tokens: 20, output_tokens: 2, reasoning_tokens: null, cache_read: null, cache_write: null };
  assert.equal(db.insertUsageSnapshot(snap), "accepted");
  assert.equal(other.insertUsageSnapshot({ ...snap, collector_run_id: "b" }), "duplicate");
  assert.equal(other.insertUsageSnapshot({ ...snap, event_id: "event-old", collector_run_id: "b", created: 1000 }), "out_of_order");
  assert.equal(db.insertUsageSnapshot({ ...snap, event_id: "event-same-time", input_tokens: 21 }), "out_of_order");
  assert.equal(raw.prepare("SELECT COUNT(*) n FROM usage_snapshots").get()?.n, 3);
  assert.equal(raw.prepare("SELECT MAX(created) latest FROM usage_snapshots").get()?.latest, 2000);
  const counters = raw.prepare("SELECT SUM(duplicate_events) d,SUM(out_of_order_events) o FROM collector_runs").get();
  assert.equal(counters?.d, 1);
  assert.equal(counters?.o, 2);
  assert.equal(db.getTokenQuality("s", 3000, 4000), "missing", "旧快照不代表本步用量");
  assert.equal(db.getTokenQuality("s", 1000, 2000), "ambiguous", "窗口内有会话快照仍无法证明单步归属");
});

it("旧库迁移保留耗时和累计 token，只将 token 质量默认标为 legacy", t => {
  const { raw, path } = fixture(t);
  raw.exec("DROP INDEX idx_steps_collector; ALTER TABLE steps DROP COLUMN collector_run_id; ALTER TABLE steps DROP COLUMN token_quality; ALTER TABLE usage_snapshots DROP COLUMN collector_run_id; DROP INDEX idx_usage_event; ALTER TABLE usage_snapshots DROP COLUMN event_id;");
  raw.exec("INSERT INTO steps(ts,session_id,agent,provider,model,kind,machine,status,capture_version,quality,total_ms,input_tokens) VALUES(1,'s','build','p','m','primary','local','completed',2,'bounded',20,100)");
  const migrated = openDb(path);
  migrated.close();
  const row = raw.prepare("SELECT token_quality,total_ms,input_tokens FROM steps").get();
  assert.equal(row?.token_quality, "legacy");
  assert.equal(row?.total_ms, 20);
  assert.equal(row?.input_tokens, 100);
});

it("真实 hook 流中 usage 重复不结算 step，token 不倒灌，清理能关闭实例并回收行", async t => {
  const { path, raw } = fixture(t);
  const hooks = new Map<string, (event: any) => void>();
  let deliver: ((result: IteratorResult<any>) => void) | undefined;
  const previous = process.env.OPENCODE_BUDGET_DB;
  process.env.OPENCODE_BUDGET_DB = path;
  const cleanup = await plugin.setup({
    options: {}, location: { project: { canonical: null }, directory: process.cwd() },
    session: { hook: async (name: string, hook: (event: any) => void) => { hooks.set(name, hook); } },
    tool: { hook: async () => {} },
    event: { subscribe: ({ signal }: { signal: AbortSignal }) => ({
      [Symbol.asyncIterator]() { return this; },
      next() { return new Promise<IteratorResult<any>>(resolve => {
        deliver = resolve;
        if (signal.aborted) resolve({ done: true, value: undefined });
        else signal.addEventListener("abort", () => resolve({ done: true, value: undefined }), { once: true });
      }); },
    }) },
  } as any);
  if (previous === undefined) delete process.env.OPENCODE_BUDGET_DB;
  else process.env.OPENCODE_BUDGET_DB = previous;
  assert.equal(typeof cleanup, "function");
  t.after(() => cleanup?.());
  const request = { sessionID: "hook-session", agent: "build", model: { id: "m", providerID: "p" }, options: {}, kind: "primary" };
  const begin = () => {
    hooks.get("context")!(request);
    hooks.get("http.request")!(request);
    hooks.get("http.response")!(request);
  };
  const send = async (event: any) => {
    assert.ok(deliver);
    deliver({ done: false, value: event });
    await new Promise(resolve => setImmediate(resolve));
  };
  begin();
  const usage = { id: "hook-event", type: "session.usage.updated", created: Date.now(),
    data: { sessionID: request.sessionID, tokens: { input: 1000, output: 100 } } };
  await send(usage);
  await send(usage);
  assert.equal(raw.prepare("SELECT COUNT(*) n FROM steps WHERE status='completed'").get()?.n, 0);
  begin();
  const completed = raw.prepare("SELECT * FROM steps WHERE status='completed'").get();
  assert.equal(completed?.capture_version, 3);
  assert.equal(completed?.quality, "bounded");
  assert.equal(completed?.step_interval_ms, completed?.total_ms);
  assert.equal(completed?.model_ms, null, "边界耗时不能假装精确模型耗时");
  assert.equal(completed?.token_quality, "ambiguous");
  assert.equal(completed?.input_tokens, null);
  assert.equal(completed?.output_tokens, null);
  await cleanup?.();
  const last = raw.prepare("SELECT * FROM steps ORDER BY id DESC LIMIT 1").get();
  assert.equal(last?.completion_source, "collector_stopped");
  assert.equal(last?.status, "incomplete");
  assert.equal(raw.prepare("SELECT duplicate_events d FROM collector_runs").get()?.d, 1);
});

function harness(t: import("node:test").TestContext, options: Record<string, unknown>) {
  const state = fixture(t);
  const hooks = new Map<string, (event: any) => void>();
  let deliver: ((result: IteratorResult<any>) => void) | undefined;
  const previous = process.env.OPENCODE_BUDGET_DB;
  process.env.OPENCODE_BUDGET_DB = state.path;
  const promise = plugin.setup({
    options,
    location: { project: { canonical: null }, directory: process.cwd() },
    session: { hook: async (name: string, hook: (event: any) => void) => { hooks.set(name, hook); } },
    tool: { hook: async () => {} },
    event: { subscribe: ({ signal }: { signal: AbortSignal }) => ({
      [Symbol.asyncIterator]() { return this; },
      next() { return new Promise<IteratorResult<any>>(resolve => {
        deliver = resolve;
        if (signal.aborted) resolve({ done: true, value: undefined });
        else signal.addEventListener("abort", () => resolve({ done: true, value: undefined }), { once: true });
      }); },
    }) },
  } as any);
  if (previous === undefined) delete process.env.OPENCODE_BUDGET_DB;
  else process.env.OPENCODE_BUDGET_DB = previous;
  return { ...state, hooks, promise, get deliver() { return deliver; } };
}

it("会话静默超阈值按最后活跃时刻收尾；活跃会话不受影响", async t => {
  let fakeNow = 1_000_000;
  const h = harness(t, { quietMs: 10_000, clock: () => fakeNow });
  const { hooks, raw } = h;
  const cleanup = await h.promise;
  t.after(() => cleanup?.());
  const begin = (sessionID: string) => {
    const request = { sessionID, agent: "build", model: { id: "m", providerID: "p" }, options: {}, kind: "primary" };
    hooks.get("context")!(request);
    hooks.get("http.request")!(request);
    hooks.get("http.response")!(request);
  };
  const send = async (event: any) => {
    const deliver = h.deliver;
    assert.ok(deliver);
    deliver({ done: false, value: event });
    await new Promise(resolve => setImmediate(resolve));
  };
  begin("quiet-session");
  fakeNow += 2_000;
  // 静默会话先活跃一次（模拟流式期间的事件），之后彻底沉默
  await send({ type: "session.usage.updated", id: "u0", created: fakeNow,
    data: { sessionID: "quiet-session", tokens: { input: 1, output: 1 } } });
  fakeNow += 10_000;
  begin("live-session");
  fakeNow += 1_000; // quiet 会话已静默 11s > quietMs=10s，live 会话刚活跃
  await send({ type: "session.usage.updated", id: "u1", created: fakeNow,
    data: { sessionID: "live-session", tokens: { input: 1, output: 1 } } });
  const quiet = raw.prepare("SELECT * FROM steps WHERE session_id='quiet-session'").get();
  assert.equal(quiet?.status, "completed");
  assert.equal(quiet?.completion_source, "session_quiet");
  assert.equal(quiet?.step_interval_ms, 2_000, "结算时间取最后活跃时刻而不是当前时刻");
  const live = raw.prepare("SELECT * FROM steps WHERE session_id='live-session'").get();
  assert.equal(live?.status, "streaming", "活跃会话不被静默收尾");
});

it("事件形状样本按 (type,collector) 去重记录，长字符串只记长度", async t => {
  const h = harness(t, {});
  const { raw } = h;
  const cleanup = await h.promise;
  t.after(() => cleanup?.());
  const send = async (event: any) => {
    const deliver = h.deliver;
    assert.ok(deliver);
    deliver({ done: false, value: event });
    await new Promise(resolve => setImmediate(resolve));
  };
  const event = { type: "session.usage.updated", id: "e1", created: 123,
    data: { sessionID: "s", tokens: { input: 1 }, text: "x".repeat(500) } };
  await send(event);
  await send({ ...event, id: "e2" });
  const rows = raw.prepare("SELECT type, sample FROM event_samples").all();
  assert.equal(rows.length, 1, "同类型同实例只记一次");
  const sample = JSON.parse(rows[0].sample as string);
  assert.equal(sample.type, "session.usage.updated");
  assert.equal(sample.data.text, "<len:500>", "长字符串不落库");
});

it("session.step.* 通过 assistantMessageID 精确结算模型耗时与单步 token", async t => {
  const h = harness(t, {});
  const { hooks, raw } = h;
  const cleanup = await h.promise;
  t.after(() => cleanup?.());
  const send = async (event: any) => {
    const deliver = h.deliver;
    assert.ok(deliver);
    deliver({ done: false, value: event });
    await new Promise(resolve => setImmediate(resolve));
  };
  const request = { sessionID: "exact-session", agent: "build", model: { id: "m", providerID: "p" }, options: {}, kind: "primary" };
  hooks.get("context")!(request);
  const base = Date.now();
  await send({ type: "session.step.started", created: base + 5,
    data: { sessionID: request.sessionID, assistantMessageID: "msg-1", agent: "build",
      model: { id: "m", providerID: "p" }, started: base } });
  hooks.get("http.request")!(request);
  hooks.get("http.response")!(request);
  await send({ type: "session.step.first-token", created: base + 25,
    data: { sessionID: request.sessionID, assistantMessageID: "msg-1" } });
  await send({ type: "session.step.ended", created: base + 125,
    data: { sessionID: request.sessionID, assistantMessageID: "msg-1", finish: "stop",
      tokens: { input: 120, output: 8, reasoning: 3, cache: { read: 10, write: 0 } } } });
  const row = raw.prepare("SELECT * FROM steps WHERE session_id='exact-session'").get();
  assert.equal(row?.quality, "exact");
  assert.equal(row?.completion_source, "session_step_ended");
  assert.equal(row?.token_quality, "message");
  assert.equal(row?.message_id, "msg-1");
  assert.equal(row?.model_ms, 125);
  assert.equal(row?.ttft_ms, 25);
  assert.equal(row?.input_tokens, 120);
  assert.equal(row?.output_tokens, 8);
});
