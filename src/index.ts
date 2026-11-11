import { Plugin } from "@opencode/plugin";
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
  lastActivity: number;
}

interface PendingTool {
  t0: number;
  inputChars: number;
}

interface UsageSnapshot {
  created: number;
  input: number | null;
  output: number | null;
  reasoning: number | null;
  cacheRead: number | null;
  cacheWrite: number | null;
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
    if (typeof e.created === "number") out.created = e.created;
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
    const project: string | null =
      ctx.location.project.canonical ?? ctx.location.directory ?? null;

    // usage.updated 没有 request/message ID，只能作为 session 累计快照，不能拿来消费 step 队列。
    // pending 按 session + kind 分开，避免 title/primary 互相错配。
    const pending = new Map<string, PendingRequest>();
    const latestUsage = new Map<string, UsageSnapshot>();
    const pendingTools = new Map<string, PendingTool>();
    const key = (sessionID: string, kind: string) => `${sessionID}:${kind}`;

    const finalize = (
      p: PendingRequest,
      at: number,
      source: string,
    ) => {
      if (!db || p.rowId == null) return;
      const snapshot = latestUsage.get(p.sessionID);
      // 不把未来事件的累计量倒灌到当前 step；没有快照时 token 保持 NULL。
      const usage = snapshot && snapshot.created <= at ? snapshot : null;
      db.updateStepCompletion(p.rowId, {
        total_ms: Math.max(0, at - p.t0),
        input_tokens: usage?.input ?? null,
        // usage.updated 是 session 累计快照；不能在这里按单步 maxTokens 截断，
        // 否则累计值回退，查询层的 delta 会再次失真。
        output_tokens: usage?.output ?? null,
        reasoning_tokens: usage?.reasoning ?? null,
        cache_read: usage?.cacheRead ?? null,
        cache_write: usage?.cacheWrite ?? null,
        status: "completed",
        quality: "bounded",
        completion_source: source,
      });
      p.rowId = null;
    };

    const safe = (fn: () => void) => {
      try {
        fn();
      } catch (err) {
        console.error("[budget-recorder]", err);
      }
    };

    // --- 步骤：context 记录模型/上下文/maxTokens；http.request/response 打时间点 ---
    const recordContext = (kind: string) => (event: any) => {
      safe(() => {
        const k = key(event.sessionID, kind);
        const prev = pending.get(k);
        const now = Date.now();
        if (prev) finalize(prev, now, "context_boundary");
        pending.set(k, {
          sessionID: event.sessionID,
          // 每次 context hook 都是一次新请求：t0 重置为本次，total 才是一步的耗时。
          t0: now,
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
          lastActivity: now,
        });
      });
    };

    await ctx.session.hook("context", recordContext("primary"));
    await ctx.session.hook("compaction", recordContext("compaction"));
    await ctx.session.hook("generate", recordContext("generate"));
    await ctx.session.hook("title", recordContext("title"));

    await ctx.session.hook("http.request", (event: any) => {
      safe(() => {
        const kind = event.kind ?? "primary";
        const k = key(event.sessionID, kind);
        const p = pending.get(k) ?? {
          sessionID: event.sessionID,
          t0: Date.now(),
          httpStart: null,
          agent: event.agent ?? "unknown",
          provider: event.model?.providerID ?? "unknown",
          model: event.model?.id ?? "unknown",
          kind,
          contextChars: null,
          maxTokens: null,
          rowId: null,
          lastActivity: Date.now(),
        };
        p.httpStart = Date.now();
        p.agent = event.agent ?? p.agent;
        p.lastActivity = Date.now();
        pending.set(k, p);
      });
    });

    await ctx.session.hook("http.response", (event: any) => {
      safe(() => {
        if (!db) return;
        const kind = event.kind ?? "primary";
        const p = pending.get(key(event.sessionID, kind));
        if (!p) return;
        if (p.rowId != null) return;
        const now = Date.now();
        const ttft = p.httpStart != null ? now - p.httpStart : null;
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
          capture_version: 2,
          quality: "pending",
          completion_source: null,
        });
        p.rowId = id;
        p.lastActivity = now;
      });
    });

    // --- 工具：before/after 配对算耗时 ---
    await ctx.tool.hook("execute.before", (event: any) => {
      safe(() => {
        pendingTools.set(`${event.sessionID}:${event.id}`, {
          t0: Date.now(),
          inputChars: safeChars(event.input),
        });
      });
    });

    await ctx.tool.hook("execute.after", (event: any) => {
      safe(() => {
        if (!db) return;
        const k = `${event.sessionID}:${event.id}`;
        const start = pendingTools.get(k);
        pendingTools.delete(k);
        const duration = start ? Date.now() - start.t0 : null;
        db.insertTool({
          ts: start?.t0 ?? Date.now(),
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
            const t = pickTokens(event);
            if (t.sessionID && t.done && t.created != null) {
              const snapshot: UsageSnapshot = {
                created: t.created,
                input: t.input,
                output: t.output,
                reasoning: t.reasoning,
                cacheRead: t.cacheRead,
                cacheWrite: t.cacheWrite,
              };
              latestUsage.set(t.sessionID, snapshot);
              for (const [k, p] of pending) {
                if (k.startsWith(`${t.sessionID}:`) && p.rowId != null) {
                  p.lastActivity = Date.now();
                }
              }
              db.insertUsageSnapshot({
                session_id: t.sessionID,
                created: t.created,
                input_tokens: t.input,
                output_tokens: t.output,
                reasoning_tokens: t.reasoning,
                cache_read: t.cacheRead,
                cache_write: t.cacheWrite,
              });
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
              const at = typeof e.created === "number" ? e.created : Date.now();
              for (const [k, p] of pending) {
                if (k.startsWith(`${sessionID}:`)) {
                  finalize(p, at, "session_idle");
                  if (p.rowId == null) pending.delete(k);
                }
              }
            }
          });
        }
      } catch (err) {
        if ((err as Error)?.name !== "AbortError") {
          console.error("[budget-recorder] event loop ended:", err);
        }
      }
    })();

    const timeout = setInterval(() => {
      safe(() => {
        const now = Date.now();
        for (const [k, p] of pending) {
          if (p.rowId != null && now - p.lastActivity > 5 * 60 * 1000) {
            db?.markStepIncomplete(p.rowId, "timeout");
            p.rowId = null;
            pending.delete(k);
          }
        }
      });
    }, 60 * 1000);

    return () => {
      controller.abort();
      clearInterval(timeout);
      try {
        db?.close();
      } catch {
        // 忽略关闭错误
      }
      db = null;
    };
  },
});
