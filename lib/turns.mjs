// lib/turns.mjs — 会话/轮次状态机（从 server.mjs 拆出；状态 per-manager，依赖 page 与 config 注入）。
// 负责：轮次开始/收尾、watchdog 计时、事件归属与交互解析、自动应答、取消 draining 窗口、归档与视图。
import { randomUUID } from "node:crypto";
import { FAILED_STATUS } from "./constants.mjs";

export function createTurnManager({ page, config, log = () => {}, dbg = () => {} }) {
  const {
    timeoutMs: TIMEOUT_MS,
    interactionTimeoutMs: INTERACTION_TIMEOUT_MS,
    maxTurnMs: MAX_TURN_MS,
    toolTimeoutMs: TOOL_TIMEOUT_MS,
    watchdogTickMs: WATCHDOG_TICK_MS,
    cancelGraceMs: CANCEL_GRACE_MS,
    cancelDrainMs: CANCEL_DRAIN_MS,
    maxActiveTurns: MAX_ACTIVE_TURNS,
    autoAnswer: AUTO_ANSWER,
    autoApprove: AUTO_APPROVE,
    workDirDefault: WORKDIR_DEFAULT,
  } = config;
  const turns = new Map(); // sessionId -> 活跃 turn
  // 取消后的收尾窗口：旧轮的迟到事件可能没有 traceId（真实抓包里 messageChunk 就没有），
  // 只能靠“同 session 在取消后短暂禁止开新轮”来隔离，避免串文。
  const draining = new Map(); // sessionId -> { since, turnId, traceId, ack, ackAt, terminal, terminalAt, releaseTimer }
  // 已退役的 traceId：用于丢弃旧轮迟到事件（带 traceId 的事件可直接判定）。
  const retiredTraces = new Set();
  const RETIRED_TRACE_KEEP = 200;
  // 最近完成的轮次，供 /sygj/turn 轮询拿结果。按 turn_id 归档，避免同 session 新轮覆盖旧轮。
  const finishedTurns = new Map(); // turnId -> summary
  const finishedBySession = new Map(); // sessionId -> 最近一次的 turnId
  const FINISHED_KEEP = 50;
  const FINISHED_TTL = 30 * 60 * 1000;

  function newSessionId() {
    return randomUUID().replace(/-/g, "");
  }

  function retireTrace(traceId) {
    if (!traceId) return;
    retiredTraces.add(traceId);
    if (retiredTraces.size > RETIRED_TRACE_KEEP) {
      // Set 保序，删最早的一批即可
      const drop = retiredTraces.size - RETIRED_TRACE_KEEP;
      let i = 0;
      for (const t of retiredTraces) {
        if (i++ >= drop) break;
        retiredTraces.delete(t);
      }
    }
  }

  function pendingInteractions(turn) {
    return turn.interactions.filter((i) => i.actionable && !i.answered && i.state !== "responding");
  }

  /** 从交互的 detail（可能是 JSON 串）里提取所有字符串值，用于判断两个权限是不是同一个。 */
  function detailValues(detail) {
    if (typeof detail !== "string" || !detail.trim()) return [];
    let parsed;
    try {
      parsed = JSON.parse(detail);
    } catch {
      return [detail];
    }
    const out = [];
    const walk = (v) => {
      if (typeof v === "string") out.push(v);
      else if (Array.isArray(v)) v.forEach(walk);
      else if (v && typeof v === "object") Object.values(v).forEach(walk);
    };
    walk(parsed);
    return out;
  }

  /** 两个权限是否指向同一目标：同工具，且 detail 的字符串值有交集（缺 detail 时只按工具判）。 */
  function samePermissionTarget(a, b) {
    if (!a || !b) return false;
    if (a.tool !== b.tool) return false;
    const av = detailValues(a.detail);
    const bv = detailValues(b.detail);
    if (!av.length || !bv.length) return true;
    return av.some((x) => bv.includes(x));
  }

  function interactionSummaries(turn) {
    return turn.interactions.map((i) => ({
      kind: i.kind,
      request_id: i.requestId,
      actionable: i.actionable,
      question: i.question ?? null,
      options: i.options ?? null,
      tool: i.tool ?? null,
      detail: i.detail ?? null,
      answered: i.answered,
      answer: i.answer ?? null,
      respond_hint: !i.actionable
        ? null
        : i.kind === "userQuestion"
          ? `POST /sygj/respond {"session_id":"${turn.sessionId}","turn_id":"${turn.turnId}","request_id":"${i.requestId}","text":"你的回答"}`
          : i.kind === "permission"
            ? `POST /sygj/respond {"session_id":"${turn.sessionId}","turn_id":"${turn.turnId}","request_id":"${i.requestId}","granted":true}`
            : `POST /sygj/respond {"session_id":"${turn.sessionId}","turn_id":"${turn.turnId}","request_id":"${i.requestId}",...}`,
    }));
  }

  /** 轮次响应的公共标识字段（recordFinished / turnMeta / 两个 handler 响应体 / turnView 共用）。 */
  function turnSnapshot(turn) {
    return {
      session_id: turn.sessionId,
      turn_id: turn.turnId,
      run_id: turn.runId,
      trace_id: turn.upstreamTraceId || turn.traceId,
    };
  }

  /** 派生状态视图：活跃轮次若有待应答交互，对外显示 waiting_interaction。 */
  function turnStatusView(turn) {
    return turn.done ? turn.status : pendingInteractions(turn).length ? "waiting_interaction" : turn.status;
  }

  /** 计时三字段（相对轮次开始；total_ms 按当前时刻滚动）。 */
  function turnTimings(turn) {
    return {
      first_thought_ms: turn.firstThoughtAt ? turn.firstThoughtAt - turn.startedAt : null,
      first_chunk_ms: turn.firstChunkAt ? turn.firstChunkAt - turn.startedAt : null,
      total_ms: Date.now() - turn.startedAt,
    };
  }

  /** 响应体里的思考摘录：8000 字截断并带标记（归档 summary 的 thinking 不带标记，见 recordFinished）。 */
  function thinkingExcerpt(turn) {
    return turn.thinking ? turn.thinking.slice(0, 8000) + (turn.thinking.length > 8000 ? "…[截断]" : "") : undefined;
  }

  /** 把轮次归档到 finishedTurns，供 HTTP 超时后仍可轮询结果。 */
  function recordFinished(turn, status) {
    turn.status = status;
    const summary = {
      ...turnSnapshot(turn),
      status,
      text: turn.text,
      text_bytes: Buffer.byteLength(turn.text || "", "utf8"),
      thinking: (turn.thinking || "").slice(0, 8000),
      usage: turn.usage,
      loop_end_reason: turn.loopEndReason ?? null,
      interactions: interactionSummaries(turn),
      error: turn.error && status !== "done" ? String(turn.error.message) : null,
      started_at: turn.startedAt,
      ended_at: Date.now(),
      latency_ms: Date.now() - turn.startedAt,
    };
    // 只按 turn_id 归档：同 session 的旧轮次必须保留，否则 GET /sygj/turn?turn_id=<上一轮> 会 404。
    // 容量由下面的 TTL + FINISHED_KEEP 统一淘汰，不按 session 去重。
    finishedTurns.set(turn.turnId, summary);
    finishedBySession.set(turn.sessionId, turn.turnId);
    // 淘汰过期/超量记录（TTL 不再只依赖下一条完成记录触发）
    const now = Date.now();
    for (const [k, v] of finishedTurns) {
      if (now - v.ended_at > FINISHED_TTL) {
        finishedTurns.delete(k);
        if (finishedBySession.get(v.session_id) === k) finishedBySession.delete(v.session_id);
      }
    }
    while (finishedTurns.size > FINISHED_KEEP) {
      const oldest = finishedTurns.keys().next().value;
      const v = finishedTurns.get(oldest);
      finishedTurns.delete(oldest);
      if (v && finishedBySession.get(v.session_id) === oldest) finishedBySession.delete(v.session_id);
    }
    retireTrace(turn.traceId);
    // 注意：不 retire 上游回显的 traceId。若上游对每个轮次都回同一个 trace，把它拉黑会连带
    // 把后面所有轮次的事件全部丢掉；而每轮 traceId 不同时，旧轮事件靠“与本轮 trace 不一致”就能丢弃。
    return summary;
  }

  function beginTurn(sessionId, opts = {}) {
    const existing = turns.get(sessionId);
    if (existing && !existing.done) {
      throw Object.assign(new Error("该 session 正在执行，请等待本轮结束"), { statusCode: 409 });
    }
    const drain = draining.get(sessionId);
    if (drain) {
      throw Object.assign(
        new Error("该 session 上一轮正在取消中，迟到事件可能污染本轮；请稍等一两秒重试，或换一个 session"),
        { statusCode: 409, retryable: true }
      );
    }
    if (turns.size >= MAX_ACTIVE_TURNS) {
      throw Object.assign(
        new Error(`并发轮次已达上限（${MAX_ACTIVE_TURNS}），生意管家是单窗口执行体，请减少并发`),
        { statusCode: 429 }
      );
    }
    const turnId = newSessionId();
    const turn = {
      sessionId,
      turnId,
      // 传给上游的 traceId：上游会原样回显在 sessionStart/事件里，是跨轮隔离的主键。
      traceId: turnId,
      upstreamTraceId: null, // 上游实际回显的 traceId（正常情况下等于 traceId）
      status: "dispatching", // dispatching | running | waiting_interaction | cancelling | 终态
      text: "",
      thinking: "",
      done: false,
      // 只有流式请求需要“订阅前缓冲”；非流式聚合走 turn.text，不需要逐片积压。
      streaming: opts.stream === true,
      runId: null,
      usage: { prompt_tokens: 0, completion_tokens: 0, total_tokens: 0 },
      model: null,
      startedAt: Date.now(),
      lastEventAt: Date.now(),
      firstThoughtAt: null,
      firstChunkAt: null,
      lastStatus: null,
      listeners: new Set(),
      // 订阅前缓冲：runPrompt 期间可能已经有分片到达，SSE 订阅后按原顺序回放。
      backlog: [],
      interactions: [],
      resolve: null,
      reject: null,
      // 计时状态（由 turn.watchdog 周期检查，不再持有一次性 setTimeout）：
      // silenceDeadline = 距最近一次上游活动的静默截止点；interactionDeadline = 交互等待截止点。
      silenceDeadline: 0,
      interactionDeadline: 0,
      watchdog: null,
      maxTimer: null,
      httpWaitRejected: false, // HTTP 等待已以 408 放掉，避免重复 reject
      httpWaitReleased: false, // 上面的释放是网关主动行为，之后的 close 不算客户端放弃
      // 工具执行状态：实测工具执行期间上游不发任何事件，静默计时必须切到长窗口。
      inTool: false,
      currentTool: null,
    };
    turn.promise = new Promise((resolve, reject) => {
      turn.resolve = resolve;
      turn.reject = reject;
    });
    // 完成早于任何 await 时（如派发期就失败），避免变成 unhandledRejection。
    turn.promise.catch(() => {});

    // 单轮绝对上限：无论多活跃都强制收尾。
    turn.maxTimer = setTimeout(() => {
      if (turn.done) return;
      finishTurn(turn, `单轮运行超过绝对上限（${Math.round(MAX_TURN_MS / 60000)} 分钟），已取消`, 504, FAILED_STATUS.MAX_TURN, "api_max_turn");
    }, MAX_TURN_MS);

    turns.set(sessionId, turn);
    armSilenceTimer(turn);
    turn.watchdog = setInterval(() => checkTurnDeadlines(turn), WATCHDOG_TICK_MS);
    turn.watchdog.unref?.();
    return turn;
  }

  function stopTurnWatchdog(turn) {
    if (turn.watchdog) {
      clearInterval(turn.watchdog);
      turn.watchdog = null;
    }
  }

  /**
   * 滚动静默计时：任何真实上游活动都只更新 deadline 数值（O(1)）。交互等待期间由交互计时器接管。
   * 工具执行期（turn.inTool）用更长的 TOOL_TIMEOUT_MS —— 实测该期间上游完全不发事件。
   */
  function armSilenceTimer(turn, delay) {
    if (turn.done) return;
    const base = turn.inTool ? TOOL_TIMEOUT_MS : TIMEOUT_MS;
    turn.silenceDeadline = Date.now() + (delay ?? base);
    turn.interactionDeadline = 0;
  }

  /** 交互等待上限：与静默超时完全独立，默认 900s。 */
  function armInteractionTimer(turn) {
    if (turn.done) return;
    turn.interactionDeadline = Date.now() + INTERACTION_TIMEOUT_MS;
    turn.silenceDeadline = 0;
  }

  /** watchdog 单次检查：先判交互等待截止点，再判静默截止点（与原两套 setTimeout 语义一致）。 */
  function checkTurnDeadlines(turn) {
    if (turn.done) return;
    const now = Date.now();
    if (turn.interactionDeadline && now >= turn.interactionDeadline) {
      const pending = pendingInteractions(turn);
      if (!pending.length) {
        armSilenceTimer(turn);
        return;
      }
      finishTurn(
        turn,
        `交互等待超时（${Math.round(INTERACTION_TIMEOUT_MS / 1000)}s 内未应答 ${pending.length} 个交互），已取消本轮`,
        504,
        FAILED_STATUS.INTERACTION_TIMEOUT,
        "api_interaction_timeout"
      );
      return;
    }
    if (turn.silenceDeadline && now >= turn.silenceDeadline) {
      const pending = pendingInteractions(turn);
      if (pending.length) {
        // 兜底：正常情况下交互一到就会切到交互计时器，这里只防御状态错位。
        armInteractionTimer(turn);
        return;
      }
      finishTurn(
        turn,
        turn.inTool
          ? `工具 ${turn.currentTool || ""} 执行超过 ${Math.round(TOOL_TIMEOUT_MS / 1000)}s 仍无任何事件，已取消本轮`
          : `等待生意管家回复超时（${Math.round(TIMEOUT_MS / 1000)}s 无任何事件），已取消本轮`,
        504,
        FAILED_STATUS.TIMEOUT,
        "api_timeout"
      );
    }
  }

  /**
   * 以 408 释放正在 await 的非流式 HTTP 客户端（轮次保持活跃，可继续人工/自动应答），
   * 并把计时切到交互等待窗口。幂等：已释放过则只续交互计时。
   */
  function releaseHttpWaiter(turn, entry) {
    if (turn.done) return;
    if (turn.httpWaitRejected) {
      armInteractionTimer(turn);
      return;
    }
    turn.httpWaitRejected = true;
    turn.httpWaitReleased = true; // 后续 close 事件不代表客户端放弃
    turn.status = "waiting_interaction";
    const pending = pendingInteractions(turn);
    const err = interactionPendingError(turn, pending.length ? pending : entry ? [entry] : []);
    emit(turn, { type: "waiting", error: err, interaction: entry });
    turn.reject(err);
    armInteractionTimer(turn);
  }

  function interactionPendingError(turn, pending) {
    const q = pending[0];
    const what = q.kind === "userQuestion" ? `提问：「${(q.question || "").slice(0, 120)}」` : `${q.kind}（request_id=${q.requestId}）`;
    return Object.assign(
      new Error(
        `生意管家正在等待交互应答：${what}。轮次保持活跃，请在 ${Math.round(INTERACTION_TIMEOUT_MS / 1000)}s 内调用 /sygj/respond，` +
          `或 GET /sygj/turn?turn_id=${turn.turnId} 轮询结果。`
      ),
      { statusCode: 408, interactions: interactionSummaries(turn) }
    );
  }

  /** 取消 draining 条目（校验 turnId，避免误删同 session 新一轮的标记）；返回是否释放。 */
  function releaseDrain(sessionId, turnId) {
    const cur = draining.get(sessionId);
    if (!cur || (turnId && cur.turnId !== turnId)) return false;
    if (cur.releaseTimer) clearTimeout(cur.releaseTimer);
    draining.delete(sessionId);
    return true;
  }

  /**
   * 取消后等待旧轮终态（SY-13）：旧轮没有活跃 turn 时，收到同 session 的 sessionEnd / 致命错误才提前释放 draining。
   * 带 traceId 的事件必须与旧轮 trace 一致；无 traceId 的终态（真实抓包常见）按 session 归属接受。
   */
  function noteDrainTerminal(sessionId, method, obj) {
    const d = draining.get(sessionId);
    if (!d || d.terminal) return;
    if (method !== "update.sessionEnd" && !FATAL_ERROR_METHODS.has(method)) return;
    const tid = typeof obj.traceId === "string" && obj.traceId ? obj.traceId : "";
    if (tid && d.traceId && tid !== d.traceId) return;
    d.terminal = true;
    d.terminalAt = Date.now();
    // 取消请求已被上游确认时，终态一到即可安全放开同 session；未确认则继续等到 ack 或硬上限。
    if (d.ack) releaseDrain(sessionId, d.turnId);
  }

  /**
   * 启动取消后的保守 draining 窗口（SY-13）：
   * - 取消 ack（r === "ok"）后不立刻放开：继续等旧轮终态，或 CANCEL_DRAIN_MS 保守窗口（从 ack 起算，受 CANCEL_GRACE_MS 硬上限约束）；
   * - 先收到旧轮终态（sessionEnd / 致命错误）则在 ack 后立刻放开（或已在 ack 后直接放开）；
   * - 取消未被确认（非 "ok" / 异常）：不提前放开，最多等 CANCEL_GRACE_MS 硬上限（与旧行为上限一致）；
   * - CANCEL_DRAIN_MS <= 0 时恢复旧语义（ack 即放开）。
   */
  function startDrain(turn, cancelReason) {
    const sessionId = turn.sessionId;
    const turnId = turn.turnId;
    const entry = {
      since: Date.now(),
      turnId,
      traceId: turn.upstreamTraceId || turn.traceId,
      ack: false,
      ackAt: 0,
      terminal: false,
      terminalAt: 0,
      releaseTimer: null,
    };
    const arm = (ms) => {
      if (entry.releaseTimer) clearTimeout(entry.releaseTimer);
      entry.releaseTimer = setTimeout(() => {
        if (draining.get(sessionId)?.turnId === turnId) draining.delete(sessionId);
      }, Math.max(0, ms));
      entry.releaseTimer.unref?.();
    };
    draining.set(sessionId, entry);
    // 硬上限：无论上游是否确认取消，CANCEL_GRACE_MS 后必须放开（避免 session 永久 409）。
    arm(CANCEL_GRACE_MS);
    page
      .cancel(sessionId, cancelReason)
      .then((r) => {
        log("已取消上游:", sessionId, cancelReason, r);
        const cur = draining.get(sessionId);
        if (!cur || cur.turnId !== turnId) return;
        if (r !== "ok") return; // 未确认取消：保守地继续等旧轮终态，直到 CANCEL_GRACE_MS 硬上限
        cur.ack = true;
        cur.ackAt = Date.now();
        if (cur.terminal) {
          releaseDrain(sessionId, turnId);
          return;
        }
        if (CANCEL_DRAIN_MS <= 0) {
          releaseDrain(sessionId, turnId);
          return;
        }
        // 保守窗口从 ack 起算，但不超过取消发起后的 CANCEL_GRACE_MS 硬上限。
        const deadline = Math.min(cur.ackAt + CANCEL_DRAIN_MS, cur.since + CANCEL_GRACE_MS);
        arm(deadline - Date.now());
      })
      .catch((e) => {
        log("取消上游失败:", sessionId, e?.message || e);
      });
  }

  /**
   * 收尾核心（finishTurn 与 runPrompt 派发失败共用）：置终态、清计时器、出活跃表、归档；
   * cancelReason 非空时取消上游并进入 draining 窗口，阻止同 session 立即开新轮。
   * draining 清理必须校验 turnId：极端时序下同 session 可能已开新轮并再次进入 draining，
   * 不校验会误删新轮的 draining 标记（旧 runPrompt catch 即有此竞态，阶段4修复）。
   */
  function teardownTurn(turn, err, status, cancelReason) {
    turn.done = true;
    turn.status = status;
    turn.error = err;
    stopTurnWatchdog(turn);
    clearTimeout(turn.maxTimer);
    turns.delete(turn.sessionId);
    recordFinished(turn, status);
    if (cancelReason) startDrain(turn, cancelReason);
  }

  /**
   * 统一收尾：收尾核心 + 广播 error 事件 + reject HTTP 等待。
   * cancelReason 非空时同时取消上游；异常终态会进入 draining 窗口，阻止同 session 立即开新轮。
   */
  function finishTurn(turn, message, statusCode, status, cancelReason) {
    if (turn.done) return;
    const err = Object.assign(new Error(message), { statusCode });
    teardownTurn(turn, err, status, cancelReason);
    emit(turn, { type: "error", error: err, fatal: true });
    turn.reject(err);
  }

  function emit(turn, evt) {
    // 只有流式请求、且还没有订阅者时，才把可回放的增量事件存入 backlog（按到达顺序），
    // 订阅后原样回放。既不丢分片，也不会像旧的“独立切片回放”那样把思考/正文顺序打乱。
    if (turn.streaming && !turn.listeners.size && (evt.type === "delta" || evt.type === "thought") && !turn.done) {
      if (turn.backlog.length < 5000) turn.backlog.push({ type: evt.type, text: evt.text });
      return;
    }
    for (const fn of turn.listeners) {
      try {
        fn(evt);
      } catch {}
    }
  }

  // 只有这些 method 才代表“上游真的在等用户输入”，其余（permissionReview / skillPermissionBlock）是信息性记录。
  const INFORMATIONAL_INTERACTIONS = new Set(["update.permissionReview", "update.skillPermissionBlock"]);
  // 明确属于致命错误的方法名。不要用 /error/i 一票否决：上游新增 update.toolError 之类的可恢复事件会被误杀。
  const FATAL_ERROR_METHODS = new Set(["update.sessionError", "update.error", "update.runError", "update.agentError"]);

  /** 交互通知 → 结构化摘要（requestId/问题/选项/工具名），供 API 透出与 /sygj/respond 应答。 */
  function parseInteraction(method, obj) {
    const kind = /userQuestion/i.test(method)
      ? "userQuestion"
      : /permission/i.test(method)
        ? "permission"
        : /planApproval/i.test(method)
          ? "planApproval"
          : /batchJobApproval/i.test(method)
            ? "batchJobApproval"
            : /productSelect/i.test(method)
              ? "productSelect"
              : /imageSelect/i.test(method)
                ? "imageSelect"
                : /videoSelect/i.test(method)
                  ? "videoSelect"
                  : /fileSelect/i.test(method)
                    ? "fileSelect"
                    : "other";
    const questions = Array.isArray(obj.questions)
      ? obj.questions.map((q) => ({
          question: typeof q === "string" ? q : String(q?.question ?? ""),
          options: Array.isArray(q?.options)
            ? q.options.map((o) =>
                typeof o === "string"
                  ? { label: o }
                  : { label: String(o?.label ?? o?.title ?? o?.value ?? o?.text ?? ""), description: o?.description ?? null }
              )
            : null,
        }))
      : null;
    const tool = obj.toolName || obj.tool || (obj.toolCall && obj.toolCall.name) || null;
    const detail = obj.toolParams || obj.params || obj.command || obj.path || null;
    return {
      kind,
      requestId: obj.requestId || obj.id || null,
      sandboxId: typeof obj.sandboxId === "string" ? obj.sandboxId : undefined,
      agentCode: typeof obj.agentCode === "string" ? obj.agentCode : undefined,
      question: questions?.[0]?.question ?? null,
      options: questions?.[0]?.options ?? null,
      questions,
      tool,
      // 原始请求级 traceId：权限派生 id 回退时用它判定“是不是同一个权限”。
      traceId: typeof obj.traceId === "string" ? obj.traceId : undefined,
      detail: detail && typeof detail === "object" ? JSON.stringify(detail).slice(0, 500) : detail ?? null,
      raw: obj,
    };
  }

  /**
   * 事件归属判定：这是不是“本轮”的事件？
   * 真实抓包里只有 sessionStart/performanceMetric/sessionEnd 等带 traceId，messageChunk/thoughtChunk 不带，
   * 所以：带 traceId 的按 trace 精确比对；不带 traceId 的靠时间戳 + 取消 barrier（draining）兜底。
   */
  function eventBelongsToTurn(turn, method, obj) {
    const ts = typeof obj.timestamp === "number" ? obj.timestamp : null;
    if (ts !== null) {
      // 秒级时间戳（10 位）按秒解释，避免恒小于 startedAt 把所有事件都误判为过期。
      const ms = ts < 1e11 ? ts * 1000 : ts;
      if (ms < turn.startedAt - 1000) return false;
    }
    const tid = typeof obj.traceId === "string" && obj.traceId ? obj.traceId : "";
    if (!tid) return true;
    if (retiredTraces.has(tid)) return false;
    // 本轮发出去的 traceId：上游一般原样回显。
    if (tid === turn.traceId) return true;
    // sessionStart 是代次绑定点：本轮还没绑定时允许以它绑定（时间戳已保证不是旧轮）；
    // 已绑定则必须一致，否则是别的轮的开始。
    if (method === "update.sessionStart") return !turn.upstreamTraceId;
    if (!turn.upstreamTraceId) return false;
    return tid === turn.upstreamTraceId;
  }

  function applyNotification(method, p) {
    const obj = p || {};
    const sessionId = obj.sessionId;
    const turn = sessionId ? turns.get(sessionId) : null;
    if (!turn || turn.done) {
      // 无活跃轮次的事件：取消 draining 期间用旧轮终态（sessionEnd/致命错误）提前放开同 session；其余迟到/界面事件直接丢弃。
      if (sessionId) noteDrainTerminal(sessionId, method, obj);
      return;
    }
    if (!eventBelongsToTurn(turn, method, obj)) {
      dbg("丢弃非本轮事件:", method, String(obj.traceId || "").slice(0, 8));
      return;
    }
    // 任何属于本轮的事件都证明上游活着：刷新活性，但不打断交互等待的计时语义。
    turn.lastEventAt = Date.now();
    if (!pendingInteractions(turn).length) armSilenceTimer(turn);

    if (method === "update.sessionStart") {
      // 代次绑定：本轮只接受一个 traceId。若上游自造了新 id，就在这里绑定；之后不一致的事件全部丢弃。
      if (typeof obj.traceId === "string" && obj.traceId && !turn.upstreamTraceId) {
        turn.upstreamTraceId = obj.traceId;
      }
      turn.runId = obj.runId || null;
      turn.status = pendingInteractions(turn).length ? "waiting_interaction" : "running";
      emit(turn, { type: "start", runId: turn.runId, traceId: turn.upstreamTraceId || turn.traceId, turnId: turn.turnId });
      return;
    }
    if (method === "update.thoughtChunk") {
      const delta = typeof obj.content === "string" ? obj.content : "";
      if (!delta) return;
      if (!turn.firstThoughtAt) turn.firstThoughtAt = Date.now();
      turn.thinking += delta;
      emit(turn, { type: "thought", text: delta });
      return;
    }
    // 工具生命周期：实测工具执行期间上游完全不发事件（连 traceSpan 都只在开始/结束各发一批），
    // 所以进入工具时把静默计时切到 TOOL_TIMEOUT_MS，工具结束后切回常规窗口。
    if (method === "update.toolCall") {
      const st = String((obj.toolCall && obj.toolCall.status) || obj.status || "").toLowerCase();
      const name = (obj.toolCall && obj.toolCall.name) || obj.toolName || null;
      if (/running|start|executing|pending/.test(st) || (!st && name)) {
        turn.inTool = true;
        turn.currentTool = name;
        armSilenceTimer(turn);
      } else if (/success|error|fail|complete|done|cancel|timeout/.test(st)) {
        turn.inTool = false;
        turn.currentTool = null;
        armSilenceTimer(turn);
      }
    }
    if (method === "update.toolCallResult") {
      turn.inTool = false;
      turn.currentTool = null;
      armSilenceTimer(turn);
    }
    if (method === "update.processingStatus" || method === "update.toolCall" || method === "update.toolCallGenerating") {
      let status = null;
      if (method === "update.processingStatus") status = obj.detail || obj.phase || null;
      else if (method === "update.toolCall") status = `调用工具 ${(obj.toolCall && obj.toolCall.name) || obj.toolName || ""}`.trim();
      else if (method === "update.toolCallGenerating") status = `准备工具 ${Array.isArray(obj.toolNames) ? obj.toolNames.join(",") : ""}`.trim();
      if (!status || status === turn.lastStatus) return;
      turn.lastStatus = status;
      emit(turn, { type: "status", status });
      return;
    }
    if (method === "update.messageChunk") {
      // 已核实 update.messageChunk.content 是「增量分片」：渲染进程自己就是 i.content + e.content，
      // 所以这里只做追加，不能拿它跟累积文本比对（会误删以旧文本开头的分片）。
      const delta = typeof obj.content === "string" ? obj.content : "";
      if (!delta) return;
      if (!turn.firstChunkAt) turn.firstChunkAt = Date.now();
      turn.text += delta;
      emit(turn, { type: "delta", text: delta, full: turn.text });
      return;
    }
    if (method === "update.tokenUsage") {
      if (obj.model) turn.model = obj.model;
      turn.usage.prompt_tokens += Number(obj.promptTokens || 0);
      turn.usage.completion_tokens += Number(obj.completionTokens || 0);
      turn.usage.total_tokens += Number(obj.totalTokens || 0);
      return;
    }
    if (method === "update.sessionEnd") {
      // 正常结束：清掉 408 阶段留下的临时 error，否则“成功轮次”在归档里仍带 error。
      turn.done = true;
      turn.status = "done";
      turn.error = null;
      turn.loopEndReason = obj.loopEndReason || null;
      stopTurnWatchdog(turn);
      clearTimeout(turn.maxTimer);
      emit(turn, {
        type: "end",
        loopEndReason: obj.loopEndReason || null,
        iterationCount: obj.iterationCount ?? null,
        skills: obj.skills || [],
      });
      turn.resolve(turn);
      turns.delete(sessionId);
      recordFinished(turn, "done");
      draining.delete(sessionId);
      return;
    }
    if (FATAL_ERROR_METHODS.has(method)) {
      const msg = obj.error?.message || obj.message || JSON.stringify(obj).slice(0, 500);
      finishTurn(turn, `生意管家返回错误: ${msg}`, 502, FAILED_STATUS.ERROR);
      return;
    }
    // 结算类事件：上游已裁决/已超时续跑，更新对应交互状态而不是新建待应答项。
    if (method === "update.permissionSettled" || method === "update.userQuestionTimeout") {
      if (obj.requestId) {
        const it = turn.interactions.find((i) => i.requestId === obj.requestId && !i.answered);
        if (it) {
          it.answered = true;
          it.answer = method === "update.permissionSettled" ? "settled_by_upstream" : "timeout_default_option";
          afterInteractionSettled(turn);
        }
      }
      return;
    }
    // 交互类：权限/提问/商品选择等 —— 结构化保存并透出给调用方。
    if (/permission|approval|selectRequest|userQuestion|interaction/i.test(method)) {
      const parsed = parseInteraction(method, obj);
      const informational = INFORMATIONAL_INTERACTIONS.has(method) || !parsed.requestId;
      const existing = parsed.requestId
        ? turn.interactions.find((i) => i.requestId === parsed.requestId)
        : null;
      if (existing) {
        // 同一 requestId 重复到达：只补全信息，不重复计入待应答。
        if (!existing.actionable && !informational) existing.actionable = true;
        if (!existing.tool && parsed.tool) existing.tool = parsed.tool;
        return;
      }
      const entry = {
        ...parsed,
        actionable: !informational,
        answered: !informational ? false : true, // 信息性事件不参与 pending
        answer: null,
        state: informational ? "info" : "pending",
        at: Date.now(),
      };
      turn.interactions.push(entry);
      if (turn.interactions.length > 50) turn.interactions.shift();
      log(
        "交互请求:",
        method,
        JSON.stringify({ requestId: entry.requestId, actionable: entry.actionable, tool: entry.tool }).slice(0, 240)
      );
      if (!entry.actionable) return;

      // 网关自己能答的交互（AUTO_ANSWER/AUTO_APPROVE）不释放 HTTP 等待：否则自动代答后轮次继续跑，
      // 客户端却已经收到 408，语义就错了。
      const willAutoHandle =
        (AUTO_ANSWER && entry.kind === "userQuestion") || (AUTO_APPROVE && entry.kind === "permission");

      if (!willAutoHandle) {
        // 交互出现：从“静默计时”切到“交互等待计时”，并把 HTTP 等待以 408 放掉（流式连接保持）。
        releaseHttpWaiter(turn, entry);
      } else {
        if (!turn.httpWaitRejected) turn.status = "waiting_interaction";
        armInteractionTimer(turn);
      }
      emit(turn, { type: "interaction", interaction: entry });

      // 无人值守自动应答：先用 responding 锁住，成功才置 answered，失败回滚为可人工应答。
      if (AUTO_ANSWER && entry.kind === "userQuestion") {
        const answers = { [entry.question || "question"]: AUTO_ANSWER };
        autoRespond(turn, entry, "userQuestion", { answers, questionKey: entry.question || "question", text: AUTO_ANSWER });
      }
      if (AUTO_APPROVE && entry.kind === "permission") {
        autoRespond(turn, entry, "permission", { granted: true });
      }
    }
  }

  /** 自动应答：与人工应答共用“锁-发-回滚”语义。 */
  function autoRespond(turn, entry, kind, payload) {
    if (entry.state !== "pending" || entry.answered) return;
    entry.state = "responding";
    const ctx = { sessionId: turn.sessionId, sandboxId: entry.sandboxId, agentCode: entry.agentCode };
    const fail = (reason) => {
      entry.state = "pending";
      if (turn.done) return;
      log("自动应答失败，回退为待人工应答:", entry.requestId, kind, String(reason).slice(0, 160));
      // 自动应答原本跳过 408 释放（避免代答成功后客户端误收 408）；失败后必须立即把正在 await 的
      // 非流式请求以 408 放回人工，否则它要卡到交互超时（默认 900s）才拿 504（SY-5）。
      if (!entry.answered && pendingInteractions(turn).length) releaseHttpWaiter(turn, entry);
    };
    page
      .respondInteraction(kind, entry.requestId, payload, ctx)
      .then((r) => {
        if (r === "ok") {
          entry.answered = true;
          entry.state = "answered";
          entry.answer = kind === "permission" ? "granted" : AUTO_ANSWER;
          log("自动应答成功:", entry.requestId, kind);
          afterInteractionSettled(turn);
        } else {
          fail(r);
        }
      })
      .catch((e) => fail(e?.message || e));
  }

  /** 交互全部应答后：回到 running，并恢复静默计时。 */
  function afterInteractionSettled(turn) {
    if (turn.done) return;
    if (pendingInteractions(turn).length) {
      armInteractionTimer(turn);
      return;
    }
    turn.status = "running";
    armSilenceTimer(turn);
  }

  page.onBinding = (data) => {
    const method = data.m;
    // 活性事件（traceSpan 等）只用于刷新计时，不做任何解析/转发。
    if (data.liveness) {
      let p = data.p;
      if (typeof p === "string") {
        try {
          p = JSON.parse(p);
        } catch {
          p = {};
        }
      }
      const t = p?.sessionId ? turns.get(p.sessionId) : null;
      if (t && !t.done) {
        t.lastEventAt = Date.now();
        if (!pendingInteractions(t).length) armSilenceTimer(t);
      }
      return;
    }
    let params = data.p;
    if (typeof params === "string") {
      try {
        params = JSON.parse(params);
      } catch {
        params = {};
      }
    }
    try {
      applyNotification(method, params || {});
    } catch (e) {
      log("notification 处理异常:", e.message);
    }
  };

  // CDP 真的断了（应用关闭/页面刷新/心跳连续失败）：在途轮次不可能再收到事件，立刻终结，
  // 不要让调用方白等满 TIMEOUT_MS。
  page.onDisconnect = (reason) => {
    let n = 0;
    for (const turn of [...turns.values()]) {
      if (turn.done) continue;
      finishTurn(turn, `${reason}；本轮事件已丢失`, 502, FAILED_STATUS.CDP_LOST);
      n++;
    }
    if (n) log(`CDP 断开，已终结 ${n} 个在途轮次`);
  };

  /** 跑一轮 prompt：返回 turn（已注册），并触发发送。 */
  async function runPrompt(sessionId, content, history, workDirOverride, opts = {}) {
    const turn = beginTurn(sessionId, opts);
    const { onClientGone } = opts;
    try {
      await page.ensureBridge();
      // 客户端可能在桥接/发 prompt 期间就已经断开：那时还没人监听 close，必须在这里显式检查。
      if (onClientGone?.()) {
        throw Object.assign(new Error("客户端已断开"), { statusCode: 499 });
      }
      // 优先级：请求显式指定 > SYGJ_WORKDIR 环境变量 > 生意管家全局配置
      const workDir = workDirOverride || WORKDIR_DEFAULT || (await page.getDefaultWorkDir());
      if (onClientGone?.()) {
        throw Object.assign(new Error("客户端已断开"), { statusCode: 499 });
      }
      const accepted = await page.prompt(sessionId, content, history, workDir, turn.traceId);
      dbg("prompt accepted", sessionId, JSON.stringify(accepted));
      if (accepted && accepted.status && accepted.status !== "accepted") {
        throw Object.assign(new Error(`生意管家未接受任务: ${JSON.stringify(accepted)}`), { statusCode: 502 });
      }
      // 派发期间可能已经有交互到达（把状态切到 waiting_interaction），不要覆盖回去。
      if (!turn.done && !pendingInteractions(turn).length) turn.status = "running";
    } catch (e) {
      // 客户端已经走了但 prompt 可能已落到上游：必须取消，别让它空跑。
      // 派发失败不广播 error / 不 reject（此刻还没有订阅者，HTTP 侧由调用方 catch 直接回错误）。
      const dispatched = e.statusCode === 499;
      teardownTurn(
        turn,
        e,
        dispatched ? FAILED_STATUS.CLIENT_CLOSED : FAILED_STATUS.DISPATCH_FAILED,
        dispatched ? "client_closed" : null
      );
      throw e;
    }
    return turn;
  }

  /**
   * 统一的「客户端断开守卫 + 派发」样板（chat / native / selftest 三处共用）。
   * 断开监听必须早于派发：否则 ensureBridge/prompt 期间客户端 abort 会留下无人取消的僵尸轮次。
   * 成功返回 turn；派发失败（响应已由 onDispatchError 写出）或客户端已断开时返回 null，调用方直接 return。
   */
  async function dispatchWithClientGuard(res, sessionId, content, history, workDir, opts, onDispatchError) {
    let turn = null;
    let clientGone = false;
    res.on("close", () => {
      clientGone = true;
      if (turn) abortUpstreamIfPending(turn);
    });
    res.on("error", () => {});
    try {
      turn = await runPrompt(sessionId, content, history, workDir, { ...opts, onClientGone: () => clientGone });
    } catch (e) {
      onDispatchError(e);
      return null;
    }
    if (clientGone) {
      abortUpstreamIfPending(turn);
      return null;
    }
    return turn;
  }

  /** 客户端提前断开：本轮已无人接收，及时中止上游，别让生意管家空跑。 */
  function abortUpstreamIfPending(turn, reason = "client_closed", { force = false } = {}) {
    if (!turn || turn.done) return;
    // 交互等待时网关会主动结束 HTTP 响应（408）而让轮次继续存活，这次 close 是预期行为，
    // 不能当成客户端放弃；流式路径由调用方用 force 覆盖（流不结束，close 一定是真断开）。
    if (turn.httpWaitReleased && !force) return;
    finishTurn(turn, "客户端已断开", 499, FAILED_STATUS.CLIENT_CLOSED, reason);
  }

  /** 轮次状态视图（活跃 + 最近完成），供 /sygj/turn、/sygj/turns。 */
  function turnView(t) {
    return {
      ...turnSnapshot(t),
      status: turnStatusView(t),
      elapsed_ms: Date.now() - t.startedAt,
      idle_ms: Date.now() - (t.lastEventAt || t.startedAt),
      text_len: (t.text || "").length,
      text_head: (t.text || "").slice(0, 200),
      pending_interactions: interactionSummaries(t).filter((i) => !i.answered),
      interactions: t.interactions.length ? interactionSummaries(t) : undefined,
      usage: t.usage,
      error: t.error ? String(t.error.message) : null,
    };
  }

    return {
      turns,
      draining,
      finishedTurns,
      finishedBySession,
      newSessionId,
      retireTrace,
      pendingInteractions,
      detailValues,
      samePermissionTarget,
      interactionSummaries,
      turnSnapshot,
      turnStatusView,
      turnTimings,
      thinkingExcerpt,
      recordFinished,
      beginTurn,
      stopTurnWatchdog,
      armSilenceTimer,
      armInteractionTimer,
      checkTurnDeadlines,
      releaseHttpWaiter,
      interactionPendingError,
      teardownTurn,
      finishTurn,
      emit,
      parseInteraction,
      eventBelongsToTurn,
      applyNotification,
      autoRespond,
      afterInteractionSettled,
      runPrompt,
      dispatchWithClientGuard,
      abortUpstreamIfPending,
      turnView,
    };
}
