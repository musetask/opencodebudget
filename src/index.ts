import { Plugin } from "@opencode/plugin";
import { randomUUID } from "node:crypto";
import { openDb, resolveDbPath, type BudgetDb } from "./db.ts";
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
}

interface PendingTool {
  t0: number;
  inputChars: number;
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

export default Plugin.define({
  id: "opencode-budget-recorder",
  async setup(ctx) {
    const opts = (ctx.options ?? {}) as Record<string, unknown>;
    // 测试注入：clock 提供 fake 时钟；quietMs 覆盖会话静默收尾阈值。
    const clock = typeof opts.clock === "function" ? (opts.clock as () => number) : Date.now;
    const now = () => clock();
    let db: BudgetDb | null = null;
    try {
      const dbPath = resolveDbPath(
        (ctx.options as Record<string, unknown>)?.dbPath as
          | string
          | undefined,
      );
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
    db.startCollector(runId, machine, now());
    db.reapCollectors(machine, now(), leaseMs);
    const project: string | null =
      ctx.location.project.canonical ?? ctx.location.directory ?? null;

    // usage.updated 没有 request/message ID，只能作为 session 累计快照，不能拿来消费 step 队列。
    // pending 按 session + kind 分开，避免 title/primary 互相错配。
    const pending = new Map<string, PendingRequest>();
    const exactSteps = new Map<string, ExactStep>();
    const byMessage = new Map<string, { rowId: number; t0: number; httpStart: number | null }>();
    const pendingTools = new Map<string, PendingTool>();
    // 每个 session 最近一次收到任何事件的时间：静默收尾的依据。任何事件
    // （usage/message/status/工具/context）都算活跃，长流不会因时长被误杀。
    const lastSeen = new Map<string, number>();
    let active = true;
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
        if (p) p.messageID = messageID;
        return;
      }
      const exact = exactSteps.get(k);
      if (!exact) return;
      if (type === "session.step.first-token") {
        exact.firstToken = typeof e.created === "number" ? e.created : null;
        return;
      }
      if (type !== "session.step.ended") return;
      const ended = typeof e.created === "number" ? e.created : now();
      const tokens = data.tokens && typeof data.tokens === "object" ? data.tokens : {};
      const num = (value: unknown) => typeof value === "number" && Number.isFinite(value) ? value : null;
      const cache = tokens.cache && typeof tokens.cache === "object" ? tokens.cache : {};
      const rowId = exact.rowId ?? pending.get(key(sessionID, "primary"))?.rowId;
      if (rowId != null) {
        db.updateStepExact(rowId, {
          model_ms: Math.max(0, ended - exact.started),
          step_interval_ms: exact.contextStart == null ? null : Math.max(0, ended - exact.contextStart),
          ttft_ms: exact.firstToken == null ? null : Math.max(0, exact.firstToken - exact.started),
          input_tokens: num(tokens.input),
          output_tokens: num(tokens.output),
          reasoning_tokens: num(tokens.reasoning),
          cache_read: num(cache.read),
          cache_write: num(cache.write),
          message_id: messageID,
        });
      }
      exactSteps.delete(k);
    };
    const touch = (sessionID: unknown) => {
      if (typeof sessionID === "string" && sessionID) {
        lastSeen.set(sessionID, now());
      }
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
    };

    const safe = (fn: () => void) => {
      if (!active) return;
      try {
        fn();
      } catch (err) {
        console.error("[budget-recorder]", err);
      }
    };

    // --- 静默收尾：session 超过 quietMs 没有任何事件，视为该轮已结束 ---
    // 结算时间用最后活跃时刻（真实耗时下界），不用当前时刻（会高估）。
    const sweepQuiet = () => {
      if (!db || quietMs <= 0) return;
      const t = now();
      for (const p of pending.values()) {
        if (p.rowId == null) continue;
        const last = lastSeen.get(p.sessionID);
        if (last == null || t - last < quietMs) continue;
        finalize(p, Math.max(last, p.t0), "session_quiet");
      }
    };

    // --- 事件形状诊断：每种类型首次到达时记录结构样本（内容截断），用于确认
    // session.idle 等结束信号是否真的投递到插件。只记形状不记正文。 ---
    const seenTypes = new Set<string>();
    const sampleShape = (value: unknown, depth = 0): unknown => {
      if (value == null || typeof value === "number" || typeof value === "boolean") {
        return value;
      }
      if (typeof value === "string") {
        return value.length > 64 ? `<len:${value.length}>` : value;
      }
      if (Array.isArray(value)) {
        if (depth >= 3) return `<array:${value.length}>`;
        return value.slice(0, 8).map((v) => sampleShape(v, depth + 1));
      }
      if (typeof value === "object") {
        if (depth >= 3) return "<object>";
        const out: Record<string, unknown> = {};
        for (const [k, v] of Object.entries(value as Record<string, unknown>).slice(0, 24)) {
          out[k] = sampleShape(v, depth + 1);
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
        touch(event.sessionID);
        if (prev) finalize(prev, t, "context_boundary");
        pending.set(k, {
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
        });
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
          kind: event.kind ?? p.kind,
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
        });
        p.rowId = id;
      });
    });

    // --- 工具：before/after 配对算耗时 ---
    await ctx.tool.hook("execute.before", (event: any) => {
      safe(() => {
        touch(event.sessionID);
        pendingTools.set(`${event.sessionID}:${event.id}`, {
          t0: now(),
          inputChars: safeChars(event.input),
        });
      });
    });

    await ctx.tool.hook("execute.after", (event: any) => {
      safe(() => {
        if (!db) return;
        touch(event.sessionID);
        const k = `${event.sessionID}:${event.id}`;
        const start = pendingTools.get(k);
        pendingTools.delete(k);
        const duration = start ? now() - start.t0 : null;
        db.insertTool({
          ts: start?.t0 ?? now(),
          session_id: event.sessionID,
          agent: event.agent ?? "unknown",
          tool: event.tool,
          call_id: String(event.id ?? ""),
          duration_ms: duration,
          status: event.status,
          input_chars: start?.inputChars ?? safeChars(event.input),
          output_chars: safeChars(
            (event as { result?: unknown }).result ??
              (event as { error?: unknown }).error,
          ),
          machine,
        });
      });
    });

    // --- 事件流：usage 只更新 session 累计快照；step 在 context 边界或 session idle 结算 ---
    const controller = new AbortController();
    void (async () => {
      try {
        for await (const event of ctx.event.subscribe({
          signal: controller.signal,
        })) {
          safe(() => {
            if (!db) return;
            recordEventSample(event);
            handleExactStep(event);
            // 任何带 sessionID 的事件都算该 session 活跃（静默收尾的依据）。
            touch((event as Record<string, any>)?.data?.sessionID);
            const t = pickTokens(event);
            if (t.sessionID && t.done && t.created != null) {
              db.insertUsageSnapshot({
                event_id: typeof (event as any).id === "string" ? (event as any).id : null,
                collector_run_id: runId,
                session_id: t.sessionID,
                created: t.created,
                input_tokens: t.input,
                output_tokens: t.output,
                reasoning_tokens: t.reasoning,
                cache_read: t.cacheRead,
                cache_write: t.cacheWrite,
              });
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
                if (k.startsWith(`${sessionID}:`)) {
                  finalize(p, at, "session_idle");
                  if (p.rowId == null) pending.delete(k);
                }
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
        safe(() => db?.stopCollector(runId, now()));
        active = false;
      }
    })();

    const timeout = setInterval(() => {
      safe(() => {
        const t = now();
        // 活跃实例的慢请求不按 step 年龄超时。租约失效后拒绝旧实例继续结算。
        if (!db?.heartbeatCollector(runId, t)) {
          pending.clear();
          active = false;
          controller.abort();
          return;
        }
        db.reapCollectors(machine, t, leaseMs);
        sweepQuiet();
      });
    }, 60 * 1000);
    timeout.unref();

    return () => {
      active = false;
      controller.abort();
      clearInterval(timeout);
      try {
        db?.stopCollector(runId, now());
      } catch (err) {
        console.error("[budget-recorder] stop collector failed:", err);
      } finally {
        try { db?.close(); } catch { /* 忽略关闭错误 */ }
        db = null;
      }
    };
  },
});
