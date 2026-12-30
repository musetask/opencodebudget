import { Plugin } from "@opencode/plugin";
import { createHash, randomUUID } from "node:crypto";
import { openDb, resolveDbPath, type BudgetDb, type StepForecast } from "./db.ts";
import { getMachineFingerprint } from "./fingerprint.ts";
import { estimateContextChars, safeChars } from "./recorder.ts";

interface PendingRequest {
  sessionID: string;
  t0: number;
  httpStart: number | null;
  agent: string;
  provider: string;
  model: string;
  kind: string;
  contextChars: number | null;
  maxTokens: number | null;
  rowId: number | null;
  messageID: string | null;
  /** 已知的 step 起点（started 早于 http.response 时随行落库）。 */
  modelStart: number | null;
  forecast?: StepForecast;
  taskClass?: string;
  taskScore?: number;
  /** title 响应流无法观察时的具体失败原因。 */
  titleFailure?: "title_no_body" | "title_clone_failed" | "title_read_failed";
  cancelTitleBody?: () => void;
}

interface ExactStep {
  sessionID: string;
  messageID: string;
  started: number;
  firstToken: number | null;
  rowId: number | null;
  contextStart: number | null;
}

/** 事件提取：只认实测过的 v2 事件形状，其他一律跳过（返回 done=false），绝不抛。 */
function pickTokens(event: unknown): {
  sessionID: string | null;
  created: number | null;
  input: number | null;
  output: number | null;
  reasoning: number | null;
  cacheRead: number | null;
  cacheWrite: number | null;
  done: boolean;
} {
  const out = {
    sessionID: null as string | null,
    created: null as number | null,
    input: null as number | null,
    output: null as number | null,
    reasoning: null as number | null,
    cacheRead: null as number | null,
    cacheWrite: null as number | null,
    done: false,
  };
  try {
    const e = event as Record<string, any>;
    if (typeof e.created === "number" && Number.isFinite(e.created)) out.created = e.created;
    if (e.type !== "session.usage.updated") return out;
    const data = e.data as Record<string, any> | undefined;
    if (!data || typeof data.sessionID !== "string") return out;
    out.sessionID = data.sessionID;
    const tokens = data.tokens as Record<string, any> | undefined;
    if (tokens) {
      const num = (v: unknown) =>
        typeof v === "number" && Number.isFinite(v) ? v : null;
      out.input = num(tokens.input);
      out.output = num(tokens.output);
      out.reasoning = num(tokens.reasoning);
      out.cacheRead = num(tokens.cache?.read);
      out.cacheWrite = num(tokens.cache?.write);
    }
    out.done = true;
  } catch {
    // 忽略：记录层绝不因为解析失败影响主流程
  }
  return out;
}

// 同一进程里多个采集实例（热重载 / 多 location）会收到同一条 usage 事件。
// 已由别的实例写入的快照直接跳过，避免重复事务；同一个实例的重复仍交给数据库
// 计数（duplicate_events 是采集健康指标，不在这里吞掉）。键带 dbPath，避免不同
// 账本/测试库互相干扰。
const usageSeen = new Map<string, { runId: string; at: number }>();
const USAGE_SEEN_TTL = 10 * 60 * 1000;
function usageSeenByOther(key: string, runId: string, now: number): boolean {
  const hit = usageSeen.get(key);
  if (!hit) return false;
  if (now - hit.at >= USAGE_SEEN_TTL) {
    usageSeen.delete(key);
    return false;
  }
  return hit.runId !== runId;
}
function rememberUsage(key: string, runId: string, now: number): void {
  usageSeen.set(key, { runId, at: now });
  if (usageSeen.size <= 5000) return;
  for (const [k, v] of usageSeen) {
    if (now - v.at >= USAGE_SEEN_TTL) usageSeen.delete(k);
  }
}

export default Plugin.define({
  id: "opencode-budget-recorder",
  async setup(ctx) {
    const opts = (ctx.options ?? {}) as Record<string, unknown>;
    // 测试注入：clock 提供 fake 时钟；quietMs 覆盖会话静默收尾阈值。
    const clock = typeof opts.clock === "function" ? (opts.clock as () => number) : Date.now;
    const now = () => clock();
    let db: BudgetDb | null = null;
    let dbKey = "";
    try {
      const dbPath = resolveDbPath(
        (ctx.options as Record<string, unknown>)?.dbPath as
          | string
          | undefined,
      );
      dbKey = dbPath;
      db = openDb(dbPath);
    } catch (err) {
      console.error("[budget-recorder] open db failed, disabled:", err);
      return;
    }

    const machine = getMachineFingerprint();
    const runId = randomUUID();
    const leaseMs = 5 * 60 * 1000;
    const quietMs =
      typeof opts.quietMs === "number" && Number.isFinite(opts.quietMs)
        ? opts.quietMs
        : 10 * 60 * 1000;
    // title 没有 step 事件，正常情况下靠响应体读完收尾；超时只兜底"拿不到 body"。
    const titleTimeoutMs =
      typeof opts.titleTimeoutMs === "number" && Number.isFinite(opts.titleTimeoutMs)
        ? opts.titleTimeoutMs
        : 2 * 60 * 1000;
    // 只有 before、没有 after 的工具在超过这个时长后标记 incomplete/tool_timeout。
    // 不能拿它当 duration：真实结束时间未知。
    const toolTimeoutMs =
      typeof opts.toolTimeoutMs === "number" && Number.isFinite(opts.toolTimeoutMs)
        ? opts.toolTimeoutMs
        : 30 * 60 * 1000;
    // 连续多久没有新事件才做 WAL checkpoint：空闲时回收 -wal，避免长期占用。
    const checkpointIdleMs =
      typeof opts.checkpointIdleMs === "number" && Number.isFinite(opts.checkpointIdleMs)
        ? opts.checkpointIdleMs
        : 60 * 1000;
    const stateTtlMs = Math.max(leaseMs, quietMs, titleTimeoutMs) * 2;
    db.startCollector(runId, machine, now());
    db.reapCollectors(machine, now(), leaseMs);
    const project: string | null =
      ctx.location.project.canonical ?? ctx.location.directory ?? null;

    // usage.updated 没有 request/message ID，只能作为 session 累计快照，不能拿来消费 step 队列。
    // pending 按 session + kind 分开，避免 title/primary 互相错配。
    const pending = new Map<string, PendingRequest>();
    const exactSteps = new Map<string, ExactStep>();
    // 每个 session 最近一次收到任何事件的时间：静默收尾的依据。任何事件
    // （usage/message/status/工具/context）都算活跃，长流不会因时长被误杀。
    const lastSeen = new Map<string, number>();
    // title 请求的活跃时刻单独记：title 收尾不能等整个 session 静默。
    const titleSeen = new Map<string, number>();
    let active = true;
    // 最近一次收到事件的时间：WAL checkpoint 只在空闲时执行。
    let lastEventAt = now();
    const key = (sessionID: string, kind: string) => `${sessionID}:${kind}`;
    const messageKey = (sessionID: string, messageID: string) => `${sessionID}:${messageID}`;

    const eventData = (event: unknown): Record<string, any> | null => {
      const data = (event as Record<string, any>)?.data;
      return data && typeof data === "object" ? data : null;
    };

    const handleExactStep = (event: unknown) => {
      if (!db) return;
      const e = event as Record<string, any>;
      const data = eventData(event);
      if (!data || typeof data.sessionID !== "string" || typeof data.assistantMessageID !== "string") return;
      const sessionID = data.sessionID;
      const messageID = data.assistantMessageID;
      const k = messageKey(sessionID, messageID);
      const type = e.type;
      if (type === "session.step.started") {
        const started = typeof data.started === "number" ? data.started : e.created;
        if (typeof started !== "number") return;
        const p = pending.get(key(sessionID, "primary"));
        const exact: ExactStep = {
          sessionID,
          messageID,
          started,
          firstToken: null,
          rowId: p?.rowId ?? null,
          contextStart: p?.t0 ?? null,
        };
        exactSteps.set(k, exact);
        if (p) {
          p.messageID = messageID;
          p.modelStart = started;
        }
        // 关联必须落库：实例重载后新实例没有本地状态，只能靠 (session, messageID)
        // 找回这一行，靠 model_start_at 算 model_ms。
        // started 可能晚于 http.response（本地 pending 已有行）也可能早于它
        // （行已写入但还没关联）。早于时只能在很小的时间窗里认领，窗口放宽会把
        // 同一会话上一次卡住的行错认成这一次（实测 started 与本行 ts 基本同时）。
        const rowId =
          p?.rowId ??
          (db.hasStepMessage(sessionID, messageID)
            ? null
            : db.findStreamingStep(sessionID, "primary", started - 2 * 60 * 1000)?.id ?? null);
        if (rowId != null) db.setStepStart(rowId, messageID, started);
        return;
      }
      const exact = exactSteps.get(k);
      if (!exact) {
        // 重载或 hook 缺失：没有本地 step，只能按 messageID 从库里认领这一行。
        if (type === "session.step.ended") settleEnded(sessionID, messageID, e);
        return;
      }
      if (type === "session.step.first-token") {
        exact.firstToken = typeof e.created === "number" ? e.created : null;
        return;
      }
      if (type !== "session.step.ended") return;
      settleEnded(sessionID, messageID, e, exact);
      exactSteps.delete(k);
    };

    /** 用 session.step.ended 结算：优先用本地 step，缺失时按 messageID 从库里认领。 */
    const settleEnded = (
      sessionID: string,
      messageID: string,
      e: Record<string, any>,
      exact?: ExactStep,
    ) => {
      if (!db) return;
      // 重复投递的 step.ended 或同一 message 的多条重试行：只结算一次。
      // 否则第二次 ended 会顺着 findStepByMessage 把同一 message 的其他行也改成 exact。
      if (db.hasExactStep(sessionID, messageID)) return;
      const data = eventData(e);
      if (!data) return;
      const ended = typeof e.created === "number" ? e.created : now();
      const tokens = data.tokens && typeof data.tokens === "object" ? data.tokens : {};
      const cache = tokens.cache && typeof tokens.cache === "object" ? tokens.cache : {};
      const num = (value: unknown) => typeof value === "number" && Number.isFinite(value) ? value : null;
      let rowId = exact ? (exact.rowId ?? pending.get(key(sessionID, "primary"))?.rowId ?? null) : null;
      let started = exact?.started ?? null;
      let contextStart = exact?.contextStart ?? null;
      if (rowId == null || started == null) {
        const row = db.findStepByMessage(sessionID, messageID);
        if (row) {
          rowId = rowId ?? row.id;
          started = started ?? row.model_start_at;
          contextStart = contextStart ?? row.ts;
        }
      }
      // 没有可信起点就不写 model_ms，宁可留着 incomplete 也不猜精确耗时。
      if (rowId == null || started == null) return;
      db.updateStepExact(rowId, {
        model_ms: Math.max(0, ended - started),
        step_interval_ms: contextStart == null ? null : Math.max(0, ended - contextStart),
        ttft_ms: exact?.firstToken == null ? null : Math.max(0, exact.firstToken - started),
        input_tokens: num(tokens.input),
        output_tokens: num(tokens.output),
        reasoning_tokens: num(tokens.reasoning),
        cache_read: num(cache.read),
        cache_write: num(cache.write),
        message_id: messageID,
      });
    };
    const touch = (sessionID: unknown) => {
      if (typeof sessionID === "string" && sessionID) {
        lastSeen.set(sessionID, now());
      }
    };
    const touchTitle = (sessionID: unknown, kind: string) => {
      if (kind === "title" && typeof sessionID === "string" && sessionID) {
        titleSeen.set(sessionID, now());
      }
    };

    // 收尾后从 pending 摘掉，避免已经结算的 entry 被后续请求复用（复用会带旧 t0）。
    const retire = (p: PendingRequest) => {
      p.cancelTitleBody?.();
      p.cancelTitleBody = undefined;
      if (p.kind === "title") titleSeen.delete(p.sessionID);
      const k = key(p.sessionID, p.kind);
      if (pending.get(k) === p) pending.delete(k);
    };

    const finalize = (
      p: PendingRequest,
      at: number,
      source: string,
    ) => {
      if (!db || p.rowId == null) return;
      if (at < p.t0) return;
      // 会话快照无法证明单步归属，即使落在时间窗口内也只标 ambiguous。
      // 精确 message 数据接入前不把任何累计值写入单步 token 列。
      db.updateStepCompletion(p.rowId, {
        // total_ms 保留兼容；对外区分步骤间隔和精确模型流耗时。
        total_ms: Math.max(0, at - p.t0),
        step_interval_ms: Math.max(0, at - p.t0),
        model_ms: null,
        input_tokens: null,
        output_tokens: null,
        reasoning_tokens: null,
        cache_read: null,
        cache_write: null,
        status: "completed",
        quality: "bounded",
        completion_source: source,
        token_quality: db.getTokenQuality(p.sessionID, p.t0, at),
      });
      p.rowId = null;
      retire(p);
    };

    // title 请求既没有 session.step.* 事件，也没有结束钩子。能拿到响应体时，
    // 以"响应体读完"为完成信号：口径仍是 bounded（实测端到端，但无单步 token），
    // 这样 title 不必等整个 session 静默或采集器退出才收尾。
    const finalizeTitle = (p: PendingRequest, at: number, source: string) => {
      if (!db || p.rowId == null || at < p.t0) return;
      db.updateStepCompletion(p.rowId, {
        total_ms: Math.max(0, at - p.t0),
        step_interval_ms: Math.max(0, at - p.t0),
        model_ms: null,
        input_tokens: null,
        output_tokens: null,
        reasoning_tokens: null,
        cache_read: null,
        cache_write: null,
        status: "completed",
        quality: "bounded",
        completion_source: source,
        // title 响应不计入 session 累计，窗口里出现快照也不能算到它头上。
        token_quality: "missing",
      });
      p.rowId = null;
      retire(p);
    };

    // clone 出一份响应流异步读到 done，不影响驱动读取原响应；失败就不猜，
    // 交给 titleTimeoutMs 兜底。
    const watchTitleBody = (response: unknown, p: PendingRequest) => {
      let clone: Response;
      try {
        const res = response as Response | undefined;
        if (!res || typeof res.clone !== "function") {
          p.titleFailure = "title_clone_failed";
          return;
        }
        clone = res.clone();
      } catch {
        p.titleFailure = "title_clone_failed";
        return;
      }
      void (async () => {
        try {
          const body = clone.body;
          if (!body) {
            p.titleFailure = "title_no_body";
            return;
          }
          const reader = body.getReader();
          let finished = false;
          p.cancelTitleBody = () => {
            if (!finished) void reader.cancel().catch(() => {});
          };
          try {
            for (;;) {
              const { done } = await reader.read();
              if (done) break;
            }
            finished = true;
          } finally {
            reader.releaseLock();
            p.cancelTitleBody = undefined;
          }
          safe(() => finalizeTitle(p, now(), "title_response_end"));
        } catch {
          p.titleFailure = "title_read_failed";
          // 读流失败（中断或实现差异）：保持 streaming，交给巡检收尾。
        }
      })();
    };

    const safe = (fn: () => void) => {
      if (!active) return;
      try {
        fn();
      } catch (err) {
        console.error("[budget-recorder]", err);
      }
    };

    // --- 收尾巡检 ---
    // title：响应体读完会主动收尾；拿不到 body 的，超过 titleTimeoutMs 没有
    // title 活动就标 incomplete/title_timeout，不留悬挂的 streaming。
    // 其他类型：session 超过 quietMs 没有任何事件，视为该轮已结束。
    // 结算时间用最后活跃时刻（真实耗时下界），不用当前时刻（会高估）。
    const sweepQuiet = () => {
      if (!db) return;
      const t = now();
      for (const p of pending.values()) {
        if (p.rowId == null) continue;
        if (p.kind === "title") {
          const last = titleSeen.get(p.sessionID) ?? p.t0;
          if (t - last < titleTimeoutMs) continue;
          db.markStepIncomplete(p.rowId, p.titleFailure ?? "title_timeout");
          p.rowId = null;
          retire(p);
          continue;
        }
        if (quietMs <= 0) continue;
        const last = lastSeen.get(p.sessionID);
        if (last == null || t - last < quietMs) continue;
        // 长 shell / question / 权限等待期间可能一条事件都没有，不能只凭 lastSeen
        // 就判会话静默。工具超时前视为仍活跃；超时后由 reapTools 回收，不再阻塞。
        if (db.hasRunningTool(p.sessionID, t - toolTimeoutMs)) continue;
        finalize(p, Math.max(last, p.t0), "session_quiet");
      }
      // 按 session 最近活动回收孤立状态，不按单个工具/step 的年龄回收，
      // 活跃的长任务仍然可以收到完整的 after/ended。落库关联支持晚到 ended。
      const expired = (sessionID: string, fallback: number) =>
        t - (lastSeen.get(sessionID) ?? fallback) >= stateTtlMs;
      for (const [k, p] of pending) {
        if (p.rowId == null && expired(p.sessionID, p.t0)) {
          retire(p);
        }
      }
      for (const [k, exact] of exactSteps) {
        if (expired(exact.sessionID, exact.started)) exactSteps.delete(k);
      }
      const pendingSessions = new Set([...pending.values()].map(p => p.sessionID));
      for (const [sessionID, seen] of lastSeen) {
        if (t - seen >= stateTtlMs && !pendingSessions.has(sessionID)) {
          lastSeen.delete(sessionID);
          titleSeen.delete(sessionID);
        }
      }
    };

    // --- 事件形状诊断：每种类型首次到达时记录结构样本。默认只保留字段名、
    // 类型和长度：字符串只记 `<len:N>`，provider/model 只记稳定哈希。形状变化
    // 仍可通过样本差异检测，但无法从样本反查会话/模型/正文。 ---
    const SHAPE_VERSION = 2;
    const seenTypes = new Set<string>();
    const shapeIdHash = (value: string) =>
      createHash("sha256").update(value).digest("hex").slice(0, 8);
    // provider/model 标识保留稳定值；其他字符串一律脱敏成长度。
    const isIdKey = (key: string, parentKey: string) =>
      key === "providerID" ||
      key === "providerId" ||
      key === "provider" ||
      key === "modelID" ||
      key === "modelId" ||
      key === "model" || // model 是字符串时保留稳定哈希；对象走递归
      (key === "id" && parentKey === "model");
    const sampleShape = (
      value: unknown,
      depth = 0,
      key = "",
      parentKey = "",
    ): unknown => {
      if (value == null || typeof value === "number" || typeof value === "boolean") {
        return value;
      }
      if (typeof value === "string") {
        // 根 type 是形状索引而不是可关联 ID，保留原值。
        if (depth === 1 && key === "type" && parentKey === "") return value;
        if (isIdKey(key, parentKey)) return `<id:${shapeIdHash(value)}>`;
        return `<len:${value.length}>`;
      }
      if (Array.isArray(value)) {
        if (depth >= 3) return `<array:${value.length}>`;
        return value.slice(0, 8).map((v) => sampleShape(v, depth + 1, key, parentKey));
      }
      if (typeof value === "object") {
        if (depth >= 3) return "<object>";
        const out: Record<string, unknown> = {};
        if (depth === 0) out.__shape_version = SHAPE_VERSION;
        for (const [k, v] of Object.entries(value as Record<string, unknown>).slice(0, 24)) {
          out[k] = sampleShape(v, depth + 1, k, key);
        }
        return out;
      }
      return String(value);
    };
    const recordEventSample = (event: unknown) => {
      if (!db) return;
      const type = (event as Record<string, unknown>)?.type;
      if (typeof type !== "string" || !type || seenTypes.has(type)) return;
      seenTypes.add(type);
      const sample = JSON.stringify(sampleShape(event));
      console.error(`[budget-recorder] event first-seen: ${type} ${sample.slice(0, 400)}`);
      safe(() => db!.recordEventSample(runId, type, now(), sample.slice(0, 4000)));
    };

    // --- 步骤：context 记录模型/上下文/maxTokens；http.request/response 打时间点 ---
    const recordContext = (kind: string) => (event: any) => {
      safe(() => {
        const k = key(event.sessionID, kind);
        const prev = pending.get(k);
        const t = now();
        // 先收尾上一轮再记录本轮活跃：retire 会清掉上一轮的 title 时钟。
        if (prev?.kind === "title" && prev.rowId != null) {
          db?.markStepIncomplete(prev.rowId, prev.titleFailure ?? "title_superseded");
          prev.rowId = null;
          retire(prev);
        } else if (prev) finalize(prev, t, "context_boundary");
        touch(event.sessionID);
        touchTitle(event.sessionID, kind);
        const next: PendingRequest = {
          sessionID: event.sessionID,
          // 每次 context hook 都是一次新请求：t0 重置为本次，total 才是一步的耗时。
          t0: t,
          httpStart: null,
          agent: event.agent ?? prev?.agent ?? "unknown",
          provider: event.model?.providerID ?? prev?.provider ?? "unknown",
          model: event.model?.id ?? event.model?.model ?? prev?.model ?? "unknown",
          kind,
          contextChars: estimateContextChars(event.system, event.messages),
          maxTokens:
            typeof event.options?.maxTokens === "number"
              ? event.options.maxTokens
              : (prev?.maxTokens ?? null),
          rowId: null,
          messageID: null,
          modelStart: null,
          forecast: undefined,
        };
        next.forecast = db?.forecastStep({
          machine, agent: next.agent, provider: next.provider, model: next.model,
          kind, contextChars: next.contextChars,
        });
        pending.set(k, next);
      });
    };

    await ctx.session.hook("context", recordContext("primary"));
    await ctx.session.hook("compaction", recordContext("compaction"));
    await ctx.session.hook("generate", recordContext("generate"));
    await ctx.session.hook("title", recordContext("title"));

    await ctx.session.hook("http.request", (event: any) => {
      safe(() => {
        touch(event.sessionID);
        const kind = event.kind ?? "primary";
        touchTitle(event.sessionID, kind);
        const k = key(event.sessionID, kind);
        const p = pending.get(k) ?? {
          sessionID: event.sessionID,
          t0: now(),
          httpStart: null,
          agent: event.agent ?? "unknown",
          provider: event.model?.providerID ?? "unknown",
          model: event.model?.id ?? "unknown",
          kind,
          contextChars: null,
          maxTokens: null,
          rowId: null,
          messageID: null,
          modelStart: null,
        };
        p.httpStart = now();
        p.agent = event.agent ?? p.agent;
        pending.set(k, p);
      });
    });

    await ctx.session.hook("http.response", (event: any) => {
      safe(() => {
        if (!db) return;
        touch(event.sessionID);
        const kind = event.kind ?? "primary";
        touchTitle(event.sessionID, kind);
        const p = pending.get(key(event.sessionID, kind));
        if (!p) return;
        if (p.rowId != null) return;
        const t = now();
        const ttft = p.httpStart != null ? t - p.httpStart : null;
        const id = db.insertStep({
          ts: p.t0,
          session_id: event.sessionID,
          agent: p.agent,
          provider: p.provider,
          model: p.model,
          kind,
          ttft_ms: ttft,
          total_ms: null,
          input_tokens: null,
          output_tokens: null,
          reasoning_tokens: null,
          cache_read: null,
          cache_write: null,
          context_chars: p.contextChars,
          max_tokens: p.maxTokens,
          machine,
          project,
          status: "streaming",
          capture_version: 3,
          quality: "pending",
          completion_source: null,
           collector_run_id: runId,
           token_quality: "missing",
           message_id: p.messageID,
           model_start_at: p.modelStart,
         });
        p.rowId = id;
        const task = db.recordTaskFeatures(id, p.sessionID, p.contextChars, p.agent, p.t0);
        const forecast = p.forecast ?? db.forecastStep({
          machine, agent: p.agent, provider: p.provider, model: p.model,
          kind, contextChars: p.contextChars,
        });
        db.predictStep({
          predicted_at: p.t0, session_id: p.sessionID, step_id: id,
          message_id: p.messageID, machine, agent: p.agent, provider: p.provider,
          model: p.model, kind,
          context_bucket: p.contextChars == null ? null : p.contextChars < 30000 ? "s" : p.contextChars <= 120000 ? "m" : "l",
          ...forecast,
          task_class: task.task_class, task_score: task.task_score,
        });
        if (kind === "title") watchTitleBody((event as { response?: unknown }).response, p);
      });
    });

    // --- 工具：before/after 配对算耗时 ---
    await ctx.tool.hook("execute.before", (event: any) => {
      safe(() => {
        if (!db) return;
        touch(event.sessionID);
        // 先落 running 行：after 缺失或实例重载时，巡检仍能把它标成
        // incomplete/tool_timeout，而不是让这次工具调用凭空消失。
        db.startTool({
          ts: now(),
          session_id: event.sessionID,
          agent: event.agent ?? "unknown",
          tool: event.tool,
          call_id: String(event.id ?? ""),
          duration_ms: null,
          status: "running",
          input_chars: safeChars(event.input),
          output_chars: null,
          machine,
          completion_source: null,
          collector_run_id: runId,
        });
      });
    });

    await ctx.tool.hook("execute.after", (event: any) => {
      safe(() => {
        if (!db) return;
        touch(event.sessionID);
        const callID = String(event.id ?? "");
        const outputChars = safeChars(
          (event as { result?: unknown }).result ??
            (event as { error?: unknown }).error,
        );
        const finished = db.finishTool({
          session_id: event.sessionID,
          call_id: callID,
          machine,
          now: now(),
          status: event.status ?? "completed",
          output_chars: outputChars,
        });
        if (finished) return;
        // before 缺失（插件热加载在工具执行中途）：只落可审计的完成行，不猜耗时。
        db.insertTool({
          ts: now(),
          session_id: event.sessionID,
          agent: event.agent ?? "unknown",
          tool: event.tool,
          call_id: callID,
          duration_ms: null,
          status: event.status ?? "completed",
          input_chars: safeChars(event.input),
          output_chars: outputChars,
          machine,
          completion_source: "after_only",
          collector_run_id: runId,
        });
      });
    });

    // --- 事件流：usage 只更新 session 累计快照；step 在 context 边界或 session idle 结算 ---
    const controller = new AbortController();
    let timeout: ReturnType<typeof setInterval> | undefined;
    const clearState = () => {
      for (const p of pending.values()) p.cancelTitleBody?.();
      pending.clear();
      exactSteps.clear();
      lastSeen.clear();
      titleSeen.clear();
    };
    void (async () => {
      try {
        for await (const event of ctx.event.subscribe({
          signal: controller.signal,
        })) {
          lastEventAt = now();
          safe(() => {
            if (!db) return;
            recordEventSample(event);
            handleExactStep(event);
            // 任何带 sessionID 的事件都算该 session 活跃（静默收尾的依据）。
            touch((event as Record<string, any>)?.data?.sessionID);
            const t = pickTokens(event);
            if (t.sessionID && t.done && t.created != null) {
              const eventId = typeof (event as any).id === "string" ? (event as any).id : null;
              const seenKey = eventId ? `${dbKey}:${eventId}` : null;
              // 另一实例已经写过这条快照：跳过重复事务，只保留本实例的活跃时刻。
              if (seenKey && usageSeenByOther(seenKey, runId, now())) {
                sweepQuiet();
                return;
              }
              const result = db.insertUsageSnapshot({
                event_id: eventId,
                collector_run_id: runId,
                session_id: t.sessionID,
                created: t.created,
                input_tokens: t.input,
                output_tokens: t.output,
                reasoning_tokens: t.reasoning,
                cache_read: t.cacheRead,
                cache_write: t.cacheWrite,
              });
              if (seenKey && result !== "duplicate") rememberUsage(seenKey, runId, now());
              sweepQuiet();
              return;
            }
            const e = event as Record<string, any>;
            const sessionID = e.data?.sessionID;
            const statusIdle =
              e.type === "session.status" && e.data?.status?.type === "idle";
            if (
              typeof sessionID === "string" &&
              (e.type === "session.idle" || statusIdle)
            ) {
              const at = typeof e.created === "number" ? e.created : now();
              for (const [k, p] of pending) {
                if (!k.startsWith(`${sessionID}:`)) continue;
                // title 有自己的收尾信号（响应体读完 / title_timeout），
                // 用 session idle 结算会把它算成整段会话时长。
                if (p.kind === "title") continue;
                finalize(p, at, "session_idle");
                if (p.rowId == null) pending.delete(k);
              }
            }
            sweepQuiet();
          });
        }
      } catch (err) {
        if ((err as Error)?.name !== "AbortError") {
          console.error("[budget-recorder] event loop ended:", err);
        }
      } finally {
        safe(() => db?.stopCollector(runId, now(), "event_stream_end"));
        active = false;
        clearInterval(timeout);
        clearState();
      }
    })();

    timeout = setInterval(() => {
      safe(() => {
        if (!db) return;
        const t = now();
        // 活跃实例的慢请求不按 step 年龄超时。租约失效后拒绝旧实例继续结算。
        let alive = false;
        try {
          alive = db?.heartbeatCollector(runId, t) ?? false;
        } catch (err) {
          console.error("[budget-recorder] heartbeat failed:", err);
          try { db?.stopCollector(runId, t, "db_error"); } catch { /* 尽力记录 */ }
          clearState();
          active = false;
          controller.abort();
          return;
        }
        if (!alive) {
          // 实例已被回收（通常来自下一次启动的 reap）：记录 lease_lost 后停止。
          db?.stopCollector(runId, t, "lease_lost");
          clearState();
          active = false;
          controller.abort();
          return;
        }
        db.reapCollectors(machine, t, leaseMs);
        db.reapTools(machine, t, toolTimeoutMs, "tool_timeout");
        sweepQuiet();
        // 空闲才 checkpoint：TRUNCATE 会等所有读者释放，失败只记录不阻塞事件。
        if (t - lastEventAt >= checkpointIdleMs) {
          try {
            const c = db.checkpoint("TRUNCATE");
            if (c.busy > 0 || c.checkpointed > 0) {
              console.error(
                `[budget-recorder] wal checkpoint busy=${c.busy} log=${c.log} checkpointed=${c.checkpointed}`,
              );
            }
          } catch (err) {
            console.error("[budget-recorder] wal checkpoint failed:", err);
          }
        }
      });
    }, 60 * 1000);
    timeout.unref();

    return () => {
      // 先写停止原因再 abort：事件流的 finally 也会尝试停止，先到者保留原因。
      active = false;
      clearInterval(timeout);
      try {
        db?.stopCollector(runId, now(), "plugin_unload");
      } catch (err) {
        console.error("[budget-recorder] stop collector failed:", err);
      }
      controller.abort();
      clearState();
      try { db?.close(); } catch { /* 忽略关闭错误 */ }
      db = null;
    };
  },
});
