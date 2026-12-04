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

/** 在指定库上起一个插件实例（模拟一次加载；同一进程内可起多个代表重载前后）。 */
function connect(t: import("node:test").TestContext, dbPath: string, options: Record<string, unknown>) {
  const hooks = new Map<string, (event: any) => void>();
  const toolHooks = new Map<string, (event: any) => void>();
  let deliver: ((result: IteratorResult<any>) => void) | undefined;
  const previous = process.env.OPENCODE_BUDGET_DB;
  process.env.OPENCODE_BUDGET_DB = dbPath;
  const promise = plugin.setup({
    options,
    location: { project: { canonical: null }, directory: process.cwd() },
    session: { hook: async (name: string, hook: (event: any) => void) => { hooks.set(name, hook); } },
    tool: { hook: async (name: string, hook: (event: any) => void) => { toolHooks.set(name, hook); } },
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
  return { hooks, toolHooks, promise, get deliver() { return deliver; } };
}

function harness(t: import("node:test").TestContext, options: Record<string, unknown>) {
  const state = fixture(t);
  const conn = connect(t, state.path, options);
  return {
    ...state,
    hooks: conn.hooks,
    toolHooks: conn.toolHooks,
    promise: conn.promise,
    get deliver() { return conn.deliver; },
  };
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

it("事件形状样本全局按 type 去重，长字符串只记长度", async t => {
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
    data: { sessionID: "s", model: { providerID: "qiniu", id: "deepseek-v4" },
      tokens: { input: 1 }, text: "x".repeat(500) } };
  await send(event);
  await send({ ...event, id: "e2" });
  const rows = raw.prepare("SELECT type, first_seen_at, last_seen_at, sample FROM event_shapes").all();
  assert.equal(rows.length, 1, "同类型只记一条，不按实例重复");
  assert.equal(rows[0].last_seen_at, rows[0].first_seen_at, "同实例第二次到达不再写库");
  const sample = JSON.parse(rows[0].sample as string);
  assert.equal(sample.type, "session.usage.updated");
  assert.equal(sample.data.text, "<len:500>", "长字符串不落库");
  assert.equal(sample.__shape_version, 2, "形状样本带结构版本号");
  assert.equal(sample.id, "<len:2>", "事件 ID 只记长度");
  assert.equal(sample.data.sessionID, "<len:1>", "sessionID 只记长度");
  assert.match(sample.data.model.providerID, /^<id:[0-9a-f]{8}>$/, "provider 只记稳定哈希");
  assert.match(sample.data.model.id, /^<id:[0-9a-f]{8}>$/, "model 只记稳定哈希");
  assert.ok(!JSON.stringify(sample).includes("qiniu"), "样本里不能出现 provider 原文");
  assert.ok(!JSON.stringify(sample).includes("deepseek-v4"), "样本里不能出现 model 原文");

  // 扁平 model 字符串同样保留稳定哈希，而不是脱敏成长度。
  await send({ type: "session.model.switch", model: "deepseek-v4" });
  const flat = raw.prepare("SELECT sample FROM event_shapes WHERE type='session.model.switch'").get();
  assert.match(JSON.parse(flat?.sample as string).model, /^<id:[0-9a-f]{8}>$/);
});

it("多个采集实例只保留一份事件形状样本", async t => {
  const { path, raw } = fixture(t);
  const a = connect(t, path, {});
  const b = connect(t, path, {});
  const cleanupA = await a.promise;
  const cleanupB = await b.promise;
  t.after(() => { cleanupA?.(); cleanupB?.(); });
  const send = async (deliver: ((result: IteratorResult<any>) => void) | undefined, id: string, text: string) => {
    assert.ok(deliver);
    deliver({ done: false, value: { type: "session.usage.updated", id, created: 1,
      data: { sessionID: "s", tokens: { input: 1 }, text } } });
    await new Promise(resolve => setImmediate(resolve));
  };
  await send(a.deliver, "a1", "first");
  await send(b.deliver, "b1", "second");
  const rows = raw.prepare("SELECT type, collector_run_id, sample FROM event_shapes").all();
  assert.equal(rows.length, 1, "两个实例只写一行");
  assert.equal(JSON.parse(rows[0].sample as string).data.text, "<len:6>", "后到的形状覆盖旧样本，内容仍脱敏");
});

it("多个实例收到同一条 usage 快照只写一次，同一实例重复仍计数", async t => {
  const { path, raw } = fixture(t);
  const a = connect(t, path, {});
  const b = connect(t, path, {});
  const cleanupA = await a.promise;
  const cleanupB = await b.promise;
  t.after(() => { cleanupA?.(); cleanupB?.(); });
  const send = async (deliver: ((result: IteratorResult<any>) => void) | undefined) => {
    assert.ok(deliver);
    deliver({ done: false, value: { type: "session.usage.updated", id: "u-shared", created: 1,
      data: { sessionID: "s", tokens: { input: 5, output: 1 } } } });
    await new Promise(resolve => setImmediate(resolve));
  };
  await send(a.deliver);
  await send(b.deliver); // 另一实例已写过：直接跳过
  assert.equal(
    raw.prepare("SELECT COUNT(*) n FROM usage_snapshots WHERE event_id='u-shared'").get()?.n, 1);
  assert.equal(
    raw.prepare("SELECT SUM(duplicate_events) d FROM collector_runs").get()?.d, 0,
    "跨实例跳过不记为重复投递");
  await send(a.deliver); // 同一实例再收到：仍交给数据库计数
  assert.equal(
    raw.prepare("SELECT SUM(duplicate_events) d FROM collector_runs").get()?.d, 1);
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

it("title 以响应体读完收尾：bounded 完成，不等 session 静默", async t => {
  let fakeNow = 5_000_000;
  const h = harness(t, { clock: () => fakeNow });
  const { hooks, raw } = h;
  const cleanup = await h.promise;
  t.after(() => cleanup?.());
  const base = { sessionID: "title-session", agent: "title", model: { id: "m", providerID: "p" }, options: {} };
  hooks.get("title")!({ ...base, system: [], messages: [] });
  hooks.get("http.request")!({ ...base, kind: "title" });
  fakeNow += 300;
  hooks.get("http.response")!({ ...base, kind: "title",
    response: new Response(JSON.stringify({ title: "x" })) });
  const read = () => raw.prepare("SELECT * FROM steps WHERE kind='title'").get();
  assert.equal(read()?.status, "streaming", "响应体还没读完时保持 streaming");
  for (let i = 0; i < 50 && read()?.status === "streaming"; i++) {
    await new Promise(resolve => setImmediate(resolve));
  }
  const row = read();
  assert.equal(row?.status, "completed");
  assert.equal(row?.quality, "bounded");
  assert.equal(row?.completion_source, "title_response_end");
  assert.equal(row?.token_quality, "missing");
  assert.equal(row?.total_ms, 300, "结算时刻取响应体读完的那一刻");
  assert.equal(row?.step_interval_ms, 300);
  assert.equal(row?.model_ms, null, "title 没有精确模型流耗时");
});

it("title 拿不到响应体时按 titleTimeoutMs 标 incomplete，不留悬挂", async t => {
  let fakeNow = 6_000_000;
  const h = harness(t, { clock: () => fakeNow, titleTimeoutMs: 5_000 });
  const { hooks, raw } = h;
  const cleanup = await h.promise;
  t.after(() => cleanup?.());
  const send = async (event: any) => {
    const deliver = h.deliver;
    assert.ok(deliver);
    deliver({ done: false, value: event });
    await new Promise(resolve => setImmediate(resolve));
  };
  const base = { sessionID: "stuck-title", agent: "title", model: { id: "m", providerID: "p" }, options: {} };
  hooks.get("title")!({ ...base, system: [], messages: [] });
  hooks.get("http.request")!({ ...base, kind: "title" });
  hooks.get("http.response")!({ ...base, kind: "title" });
  fakeNow += 4_000;
  await send({ type: "session.usage.updated", id: "t-u1", created: fakeNow,
    data: { sessionID: "other-session", tokens: { input: 1, output: 1 } } });
  assert.equal(
    raw.prepare("SELECT status FROM steps WHERE session_id='stuck-title'").get()?.status,
    "streaming", "未到阈值不收尾",
  );
  fakeNow += 2_000;
  await send({ type: "session.usage.updated", id: "t-u2", created: fakeNow,
    data: { sessionID: "other-session", tokens: { input: 2, output: 1 } } });
  const row = raw.prepare("SELECT * FROM steps WHERE session_id='stuck-title'").get();
  assert.equal(row?.status, "incomplete");
  assert.equal(row?.completion_source, "title_clone_failed");
});

it("title 行不被 session idle 结算成整段会话时长", async t => {
  let fakeNow = 7_000_000;
  const h = harness(t, { clock: () => fakeNow, titleTimeoutMs: 60_000 });
  const { hooks, raw } = h;
  const cleanup = await h.promise;
  t.after(() => cleanup?.());
  const send = async (event: any) => {
    const deliver = h.deliver;
    assert.ok(deliver);
    deliver({ done: false, value: event });
    await new Promise(resolve => setImmediate(resolve));
  };
  const base = { sessionID: "idle-title", agent: "title", model: { id: "m", providerID: "p" }, options: {} };
  hooks.get("title")!({ ...base, system: [], messages: [] });
  hooks.get("http.request")!({ ...base, kind: "title" });
  hooks.get("http.response")!({ ...base, kind: "title" });
  fakeNow += 30_000;
  await send({ type: "session.idle", created: fakeNow, data: { sessionID: "idle-title" } });
  const row = raw.prepare("SELECT * FROM steps WHERE session_id='idle-title'").get();
  assert.equal(row?.status, "streaming", "title 只等自己的完成信号或 title_timeout");
});

it("带 messageID 的精确事件可以补全被回收的行，普通完成信号不行", t => {
  const { db, raw } = fixture(t);
  db.startCollector("a", "local", 0);
  const id = db.insertStep(step({ collector_run_id: "a" }));
  db.stopCollector("a", 100);
  db.updateStepCompletion(id, {
    total_ms: 10, input_tokens: null, output_tokens: null, reasoning_tokens: null,
    cache_read: null, cache_write: null, status: "completed",
  });
  assert.equal(raw.prepare("SELECT status FROM steps WHERE id=?").get(id)?.status, "incomplete",
    "普通完成信号不能复活已回收的行");
  assert.equal(db.updateStepExact(id, {
    model_ms: 50, step_interval_ms: 60, ttft_ms: 10,
    input_tokens: 7, output_tokens: 3, reasoning_tokens: 1,
    cache_read: 2, cache_write: 0, message_id: "m1",
  }), true);
  const row = raw.prepare("SELECT * FROM steps WHERE id=?").get(id);
  assert.equal(row?.status, "completed");
  assert.equal(row?.quality, "exact");
  assert.equal(row?.completion_source, "session_step_ended");
  assert.equal(row?.model_ms, 50);
  assert.equal(row?.input_tokens, 7);
});

it("setStepStart 落关联；findStepByMessage 只认还需要收尾的行", t => {
  const { db, raw } = fixture(t);
  db.startCollector("a", "local", 0);
  const live = db.insertStep(step({ collector_run_id: "a", ts: 1000 }));
  db.setStepStart(live, "msg-live", 900);
  const got = db.findStepByMessage("session", "msg-live");
  assert.equal(got?.id, live);
  assert.equal(got?.ts, 1000);
  assert.equal(got?.model_start_at, 900);
  db.stopCollector("a", 2000);
  assert.equal(db.findStepByMessage("session", "msg-live")?.id, live,
    "collector_stopped 行仍可认领");
  raw.prepare("UPDATE steps SET status='incomplete', completion_source='title_timeout' WHERE id=?").run(live);
  assert.equal(db.findStepByMessage("session", "msg-live"), null,
    "其他原因回收的行不认领");
  assert.equal(db.findStepByMessage("session", "msg-unknown"), null);
});

it("没有本地 pending 时按 session 找回无 messageID 的 streaming 主步骤", t => {
  const { db } = fixture(t);
  db.startCollector("a", "local", 0);
  const older = db.insertStep(step({ collector_run_id: "a", ts: 1000 }));
  db.setStepStart(older, "msg-taken", 900);
  const fresh = db.insertStep(step({ collector_run_id: "a", ts: 5000 }));
  assert.equal(db.findStreamingStep("session", "primary", 4000)?.id, fresh);
  assert.equal(db.findStreamingStep("session", "primary", 6000), null, "窗口外不认领");
  assert.equal(db.findStreamingStep("session", "title", 0), null, "只找指定类型");
  db.stopCollector("a", 9000);
  assert.equal(db.findStreamingStep("session", "primary", 4000)?.id, fresh,
    "重载回收过的行仍可接管");
});

it("实例重载后，晚到的 step.ended 按 messageID 补全被回收的行", async t => {
  const { path, raw } = fixture(t);
  const base = 2_000_000;
  const request = { sessionID: "reload-session", agent: "build",
    model: { id: "m", providerID: "p" }, options: {} };
  const a = connect(t, path, { clock: () => base });
  const cleanupA = await a.promise;
  a.hooks.get("context")!({ ...request, kind: "primary" });
  a.hooks.get("http.request")!({ ...request, kind: "primary" });
  a.hooks.get("http.response")!({ ...request, kind: "primary" });
  const deliverA = a.deliver;
  assert.ok(deliverA);
  deliverA({ done: false, value: { type: "session.step.started", created: base + 400,
    data: { sessionID: request.sessionID, assistantMessageID: "msg-reload", started: base } } });
  await new Promise(resolve => setImmediate(resolve));
  const linked = raw.prepare("SELECT id, message_id, model_start_at FROM steps").get();
  assert.equal(linked?.message_id, "msg-reload", "关联必须落库，重载后才找得回");
  assert.equal(linked?.model_start_at, base);

  await cleanupA?.(); // 重载：旧实例停止，在途行被回收
  assert.equal(
    raw.prepare("SELECT completion_source FROM steps").get()?.completion_source,
    "collector_stopped",
  );

  const b = connect(t, path, { clock: () => base });
  const cleanupB = await b.promise;
  t.after(() => cleanupB?.());
  const deliverB = b.deliver;
  assert.ok(deliverB);
  deliverB({ done: false, value: { type: "session.step.ended", created: base + 1_500,
    data: { sessionID: request.sessionID, assistantMessageID: "msg-reload",
      tokens: { input: 10, output: 2, reasoning: 1, cache: { read: 5, write: 0 } } } } });
  await new Promise(resolve => setImmediate(resolve));
  const row = raw.prepare("SELECT * FROM steps WHERE id=?").get(linked?.id);
  assert.equal(row?.status, "completed");
  assert.equal(row?.quality, "exact");
  assert.equal(row?.completion_source, "session_step_ended");
  assert.equal(row?.model_ms, 1_500);
  assert.equal(row?.step_interval_ms, 1_500);
  assert.equal(row?.input_tokens, 10);
  assert.equal(row?.output_tokens, 2);
  assert.equal(row?.cache_read, 5);
  assert.equal(row?.token_quality, "message");
});

it("重载后新实例收到 step.started，按 session 找回旧实例的 streaming 行", async t => {
  const { path, raw } = fixture(t);
  const request = { sessionID: "orphan-session", agent: "build",
    model: { id: "m", providerID: "p" }, options: {} };
  const a = connect(t, path, {});
  const cleanupA = await a.promise;
  t.after(() => cleanupA?.());
  a.hooks.get("context")!({ ...request, kind: "primary" });
  a.hooks.get("http.request")!({ ...request, kind: "primary" });
  a.hooks.get("http.response")!({ ...request, kind: "primary" });
  const seeded = raw.prepare("SELECT id, status, message_id FROM steps").get();
  assert.equal(seeded?.status, "streaming");
  assert.equal(seeded?.message_id, null);

  const b = connect(t, path, {});
  const cleanupB = await b.promise;
  t.after(() => cleanupB?.());
  const deliverB = b.deliver;
  assert.ok(deliverB);
  const started = Date.now() - 500;
  deliverB({ done: false, value: { type: "session.step.started", created: Date.now(),
    data: { sessionID: request.sessionID, assistantMessageID: "msg-orphan", started } } });
  await new Promise(resolve => setImmediate(resolve));
  const linked = raw.prepare("SELECT message_id, model_start_at FROM steps WHERE id=?").get(seeded?.id);
  assert.equal(linked?.message_id, "msg-orphan");
  assert.equal(linked?.model_start_at, started);
});

it("重复的 step.ended 只结算一行，不把同一 message 的其他行也改成 exact", async t => {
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
  const request = { sessionID: "dup-ended", agent: "build",
    model: { id: "m", providerID: "p" }, options: {}, kind: "primary" };
  const begin = () => {
    hooks.get("context")!(request);
    hooks.get("http.request")!(request);
    hooks.get("http.response")!(request);
  };
  const base = Date.now();
  const started = (id: string, at: number) => ({
    type: "session.step.started", id, created: at,
    data: { sessionID: request.sessionID, assistantMessageID: "msg-dup-ended", started: at },
  });
  const ended = (id: string, at: number) => ({
    type: "session.step.ended", id, created: at,
    data: { sessionID: request.sessionID, assistantMessageID: "msg-dup-ended",
      tokens: { input: 10, output: 2 } },
  });
  begin();
  await send(started("s1", base));
  begin(); // 第二条重试行：上一条按 context_boundary 结算成 bounded
  await send(started("s2", base + 20));
  await send(ended("e1", base + 100));
  await send(ended("e2", base + 200)); // 重复 ended
  const rows = raw.prepare(`SELECT id, quality, status FROM steps
    WHERE session_id='dup-ended' AND message_id='msg-dup-ended' ORDER BY id`).all();
  assert.ok(rows.length >= 2, "两条重实行都关联到同一 message");
  assert.equal(rows.filter(r => r.quality === "exact").length, 1, "只允许一条 exact");
});

it("有未结束的工具时不按会话静默提前收尾", async t => {
  let fakeNow = 9_000_000;
  const h = harness(t, { quietMs: 10_000, toolTimeoutMs: 60_000, clock: () => fakeNow });
  const { hooks, toolHooks, raw } = h;
  const cleanup = await h.promise;
  t.after(() => cleanup?.());
  const send = async (event: any) => {
    const deliver = h.deliver;
    assert.ok(deliver);
    deliver({ done: false, value: event });
    await new Promise(resolve => setImmediate(resolve));
  };
  const request = { sessionID: "tool-quiet", agent: "build",
    model: { id: "m", providerID: "p" }, options: {}, kind: "primary" };
  hooks.get("context")!(request);
  hooks.get("http.request")!(request);
  hooks.get("http.response")!(request);
  toolHooks.get("execute.before")!({ sessionID: "tool-quiet", id: "call-1", tool: "question", input: {} });
  fakeNow += 11_000; // 已超过 quietMs，但工具仍在等待
  await send({ type: "session.usage.updated", id: "q1", created: fakeNow,
    data: { sessionID: "other", tokens: { input: 1, output: 1 } } });
  const during = raw.prepare("SELECT status FROM steps WHERE session_id='tool-quiet'").get();
  assert.equal(during?.status, "streaming", "活跃工具期间不静默收尾");
  fakeNow += 700_000; // 工具超过 stateTtl，视为失联，允许收尾
  await send({ type: "session.usage.updated", id: "q2", created: fakeNow,
    data: { sessionID: "other", tokens: { input: 2, output: 1 } } });
  const after = raw.prepare("SELECT status, completion_source FROM steps WHERE session_id='tool-quiet'").get();
  assert.equal(after?.status, "completed");
  assert.equal(after?.completion_source, "session_quiet");
});

it("同一条 step.started 被多个实例收到时只认领一次", async t => {
  const { path, raw, db } = fixture(t);
  const request = { sessionID: "dup-session", agent: "build",
    model: { id: "m", providerID: "p" }, options: {} };
  const a = connect(t, path, {});
  const cleanupA = await a.promise;
  t.after(() => cleanupA?.());
  a.hooks.get("context")!({ ...request, kind: "primary" });
  a.hooks.get("http.request")!({ ...request, kind: "primary" });
  a.hooks.get("http.response")!({ ...request, kind: "primary" });
  const started = Date.now() - 1_000;
  const deliverA = a.deliver;
  assert.ok(deliverA);
  deliverA({ done: false, value: { type: "session.step.started", created: Date.now(),
    data: { sessionID: request.sessionID, assistantMessageID: "msg-dup", started } } });
  await new Promise(resolve => setImmediate(resolve));
  // 另一条同会话、无 messageID 的 streaming 行（重载前卡住的那种）
  db.insertStep(step({ session_id: request.sessionID, ts: Date.now() - 500, collector_run_id: null }));

  const b = connect(t, path, {});
  const cleanupB = await b.promise;
  t.after(() => cleanupB?.());
  const deliverB = b.deliver;
  assert.ok(deliverB);
  deliverB({ done: false, value: { type: "session.step.started", created: Date.now(),
    data: { sessionID: request.sessionID, assistantMessageID: "msg-dup", started } } });
  await new Promise(resolve => setImmediate(resolve));
  const owners = raw.prepare("SELECT COUNT(*) n FROM steps WHERE message_id='msg-dup'").get();
  assert.equal(owners?.n, 1, "同一条 message 只能挂到一行");
});

it("工具先落 running 行，after 用库里的起点算耗时", t => {
  const { db, raw } = fixture(t);
  db.startCollector("a", "local", 1000);
  const id = db.startTool({
    ts: 1000, session_id: "s", agent: "build", tool: "shell", call_id: "c1",
    duration_ms: null, status: "running", input_chars: 5, output_chars: null,
    machine: "local", collector_run_id: "a",
  });
  assert.equal(raw.prepare("SELECT status FROM tool_calls WHERE id=?").get(id)?.status, "running");
  assert.equal(db.hasRunningTool("s", 500), true);
  assert.equal(db.hasRunningTool("s", 1500), false, "起点早于窗口就不算活跃");
  assert.equal(db.finishTool({
    session_id: "s", call_id: "c1", machine: "local", now: 1200,
    status: "completed", output_chars: 7,
  }), true);
  const row = raw.prepare("SELECT * FROM tool_calls WHERE id=?").get(id);
  assert.equal(row?.status, "completed");
  assert.equal(row?.duration_ms, 200);
  assert.equal(row?.output_chars, 7);
  assert.equal(row?.completion_source, "after");
  assert.equal(db.hasRunningTool("s", 500), false);
});

it("只有 before 的工具超时后标记 tool_timeout，不伪造 duration", t => {
  const { db, raw } = fixture(t);
  db.startCollector("a", "local", 1000);
  const run = (callID: string, ts: number) => db.startTool({
    ts, session_id: "s", agent: "build", tool: "shell", call_id: callID,
    duration_ms: null, status: "running", input_chars: 5, output_chars: null,
    machine: "local", collector_run_id: "a",
  });
  run("old", 1000);
  run("fresh", 9000);
  assert.equal(db.reapTools("local", 10_000, 2_000, "tool_timeout"), 1);
  const old = raw.prepare("SELECT status, duration_ms, completion_source FROM tool_calls WHERE call_id='old'").get();
  assert.equal(old?.status, "incomplete");
  assert.equal(old?.duration_ms, null, "不猜耗时");
  assert.equal(old?.completion_source, "tool_timeout");
  assert.equal(raw.prepare("SELECT status FROM tool_calls WHERE call_id='fresh'").get()?.status, "running");
  // 超时行在 after 到达前保持 NULL 耗时；晚到的 after 用真实起点补全。
  assert.equal(db.finishTool({
    session_id: "s", call_id: "old", machine: "local", now: 20_000,
    status: "completed", output_chars: 1,
  }), true);
  const rescued = raw.prepare("SELECT status, duration_ms, completion_source FROM tool_calls WHERE call_id='old'").get();
  assert.equal(rescued?.status, "completed");
  assert.equal(rescued?.duration_ms, 19_000);
  assert.equal(rescued?.completion_source, "after");
});

it("采集器停止写入 stop_reason，reaper 记 lease_expired 并回收 running 工具", t => {
  const { db, raw } = fixture(t);
  db.startCollector("a", "local", 1000);
  db.startCollector("b", "local", 1000);
  const run = (runID: string, callID: string) => db.startTool({
    ts: 1000, session_id: `ses-${runID}`, agent: "build", tool: "shell", call_id: callID,
    duration_ms: null, status: "running", input_chars: 5, output_chars: null,
    machine: "local", collector_run_id: runID,
  });
  run("a", "c1");
  run("b", "c2");
  db.stopCollector("a", 2000, "plugin_unload");
  assert.equal(raw.prepare("SELECT stop_reason FROM collector_runs WHERE run_id='a'").get()?.stop_reason, "plugin_unload");
  assert.equal(raw.prepare("SELECT status, completion_source FROM tool_calls WHERE call_id='c1'").get()?.completion_source, "collector_stopped");
  // 重载后新实例的 after 晚到：仍能补全被回收的工具行。
  assert.equal(db.finishTool({
    session_id: "ses-a", call_id: "c1", machine: "local", now: 2500,
    status: "completed", output_chars: 3,
  }), true);
  const rescued = raw.prepare("SELECT status, duration_ms, completion_source FROM tool_calls WHERE call_id='c1'").get();
  assert.equal(rescued?.status, "completed");
  assert.equal(rescued?.duration_ms, 1500);
  assert.equal(rescued?.completion_source, "after");

  db.reapCollectors("local", 5000, 3000); // b 心跳过期
  assert.equal(raw.prepare("SELECT stop_reason FROM collector_runs WHERE run_id='b'").get()?.stop_reason, "lease_expired");
  assert.equal(raw.prepare("SELECT completion_source FROM tool_calls WHERE call_id='c2'").get()?.completion_source, "collector_stopped");

  db.stopCollector("a", 6000, "event_stream_end");
  assert.equal(raw.prepare("SELECT stop_reason FROM collector_runs WHERE run_id='a'").get()?.stop_reason,
    "plugin_unload", "已停止实例的停止原因不被后到调用覆盖");
});

it("execute.after 没有 before 时落 after_only 行，不猜耗时", async t => {
  const h = harness(t, {});
  const { toolHooks, raw } = h;
  const cleanup = await h.promise;
  t.after(() => cleanup?.());
  toolHooks.get("execute.after")!({
    sessionID: "s", id: "c9", agent: "build", tool: "read",
    status: "completed", input: { path: "/x" }, result: "ok",
  });
  const row = raw.prepare("SELECT status, duration_ms, completion_source FROM tool_calls WHERE call_id='c9'").get();
  assert.equal(row?.status, "completed");
  assert.equal(row?.duration_ms, null);
  assert.equal(row?.completion_source, "after_only");
});
