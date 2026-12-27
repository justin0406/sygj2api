// lib/http-router.mjs — HTTP 路由与 OpenAI 兼容端点（从 server.mjs 拆出；依赖注入 config/page/turns）。
// 负责：Host/Origin/Fetch-Metadata 校验、健康/状态、模型目录、/v1/chat/completions、/sygj/* 原生与调试端点。
import http from "node:http";
import fs from "node:fs/promises";
import path from "node:path";
import { timingSafeEqual } from "node:crypto";
import {
  json,
  errBody,
  messageText,
  encodeSseComment,
  sseHead,
  sseSend,
  budgetHistory,
  buildHistory,
  respondPayloadError,
  newCompletionId,
} from "./openai.mjs";

export function createHttpServer({ page, turns: tm, config, log = () => {}, dbg = () => {} }) {
  const {
    turns,
    draining,
    finishedTurns,
    finishedBySession,
    newSessionId,
    pendingInteractions,
    samePermissionTarget,
    interactionSummaries,
    turnSnapshot,
    turnStatusView,
    turnTimings,
    thinkingExcerpt,
    turnView,
    runPrompt,
    dispatchWithClientGuard,
    abortUpstreamIfPending,
    afterInteractionSettled,
  } = tm;
  const {
    port: PORT,
    cdpHost: CDP_HOST,
    cdpPort: CDP_PORT,
    apiToken: API_TOKEN,
    appName: APP_NAME,
    timeoutMs: TIMEOUT_MS,
    interactionTimeoutMs: INTERACTION_TIMEOUT_MS,
    debugEndpoints: DEBUG_ENDPOINTS,
    fallbackModels: FALLBACK_MODELS,
    shotDir: SHOT_DIR,
    streamThinking: STREAM_THINKING,
    sseKeepaliveMs: SSE_KEEPALIVE_MS,
    historyMaxChars: HISTORY_MAX_CHARS,
    historyItemMaxChars: HISTORY_ITEM_MAX_CHARS,
    reuseSessionHistory: REUSE_SESSION_HISTORY,
    autoApprove: AUTO_APPROVE,
    allowedOrigins: ALLOWED_ORIGINS,
  } = config;

async function readBody(req) {
  const chunks = [];
  let size = 0;
  for await (const c of req) {
    size += c.length;
    if (size > 20 * 1024 * 1024) {
      throw Object.assign(new Error("请求体过大（>20MB）"), { statusCode: 413 });
    }
    chunks.push(c);
  }
  if (!chunks.length) return {};
  const raw = Buffer.concat(chunks).toString("utf8");
  let parsed;
  try {
    parsed = JSON.parse(raw);
  } catch {
    throw Object.assign(new Error("请求体不是合法 JSON"), { statusCode: 400 });
  }
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
    throw Object.assign(new Error("请求体必须是 JSON 对象"), { statusCode: 400 });
  }
  return parsed;
}
function checkAuth(req) {
  if (!API_TOKEN) return true;
  const h = req.headers.authorization || "";
  const bearer = h.startsWith("Bearer ") ? h.slice(7) : "";
  const key = req.headers["x-api-key"] || "";
  return safeEqual(bearer, API_TOKEN) || safeEqual(key, API_TOKEN);
}

/** 定长比较，避免把 token 比对暴露成前缀侧信道（成本极低，顺手加固）。 */
function safeEqual(a, b) {
  const x = Buffer.from(String(a ?? ""), "utf8");
  const y = Buffer.from(String(b ?? ""), "utf8");
  if (x.length !== y.length) return false;
  return timingSafeEqual(x, y);
}

/**
 * 解析客户端指定的 session_id。
 * 不再“清洗非法字符”：静默清洗会把 "!!!" 之类变成空串，多个不同请求共用一个 "" key 互相 409。
 * 返回 null 表示非法（调用方回 400），未提供则生成新 id。
 */
function resolveSessionId(raw) {
  const s = String(raw ?? "").trim();
  if (!s) return newSessionId();
  if (!/^[A-Za-z0-9_-]{1,64}$/.test(s)) return null;
  return s;
}
/** 错误响应体：带出本轮已发生的交互（提问/权限），调用方才知道卡在哪。 */
function errBodyWithTurn(e, turn, sessionId) {
  const body = errBody(e.message, "sygj_upstream_error");
  body.sygj = {
    session_id: sessionId,
    turn_id: turn?.turnId ?? null,
    status: turn ? turnStatusView(turn) : "unknown",
    elapsed_ms: turn ? Date.now() - turn.startedAt : null,
  };
  if (turn && turn.interactions.length) body.sygj.interactions = interactionSummaries(turn);
  if (e.statusCode) body.error.code = String(e.statusCode);
  return body;
}
async function handleChatCompletions(req, res, body) {
  const messages = Array.isArray(body.messages) ? body.messages : null;
  if (!messages || messages.length === 0) {
    return json(res, 400, errBody("messages 不能为空", "invalid_request_error"));
  }
  if (messages.some((m) => !m || typeof m !== "object")) {
    return json(res, 400, errBody("messages 的元素必须是对象", "invalid_request_error"));
  }
  const userMsgs = messages.filter((m) => m.role === "user");
  const lastUser = userMsgs[userMsgs.length - 1];
  if (!lastUser) return json(res, 400, errBody("缺少 role=user 的消息", "invalid_request_error"));
  let content = messageText(lastUser).trim();
  // 合并全部 system 消息（按原顺序，空段丢弃，以空行分隔），不再只取第一条（SY-12）。
  const sys = messages
    .filter((m) => m.role === "system")
    .map((m) => messageText(m).trim())
    .filter(Boolean)
    .join("\n\n");
  if (sys) content = `[系统指令] ${sys}\n\n${content}`;
  if (!content) return json(res, 400, errBody("user 消息内容为空", "invalid_request_error"));

  const explicitSession = body.session_id || req.headers["x-sygj-session"];
  const sessionId = resolveSessionId(explicitSession);
  if (sessionId === null) {
    return json(res, 400, errBody("session_id 只能包含字母、数字、下划线和连字符，长度 1~64", "invalid_request_error"));
  }
  // 显式复用 session 时上游会话自身已有上下文，默认不重发 messages 历史（SY-12）。
  const history = explicitSession && !REUSE_SESSION_HISTORY ? [] : buildHistory(messages, lastUser, HISTORY_MAX_CHARS, HISTORY_ITEM_MAX_CHARS);
  const workDir = String(body.work_dir || req.headers["x-sygj-workdir"] || "").trim();
  const stream = body.stream === true;
  const model = body.model || "advanced";
  const created = Math.floor(Date.now() / 1000);
  const id = newCompletionId();

  const headers = { "x-sygj-session": sessionId };
  // 派发失败也回带 session，调用方才能用 /sygj/turn 追溯已归档的失败轮次。
  const turn = await dispatchWithClientGuard(res, sessionId, content, history, workDir, { stream }, (e) =>
    json(res, e.statusCode || 502, errBodyWithTurn(e, null, sessionId), headers)
  );
  if (!turn) return;

  if (stream) {
    res.setHeader("x-sygj-session", sessionId);
    res.setHeader("x-sygj-turn", turn.turnId);
    sseHead(res);
    let closed = false;
    const wantThinking = STREAM_THINKING && body.stream_thinking !== false;
    const sseComment = (name, obj) => {
      if (closed || res.writableEnded || res.destroyed) return;
      res.write(encodeSseComment(name, obj));
    };
    // 空闲心跳：任何 finish/close 路径都要清理，避免 interval 泄漏到已结束的响应上。
    let keepaliveTimer = null;
    const stopKeepalive = () => {
      if (keepaliveTimer) {
        clearInterval(keepaliveTimer);
        keepaliveTimer = null;
      }
    };
    if (SSE_KEEPALIVE_MS > 0) {
      keepaliveTimer = setInterval(() => {
        if (closed || res.writableEnded || res.destroyed) {
          stopKeepalive();
          return;
        }
        sseComment("keepalive", {
          status: turnStatusView(turn),
          idle_ms: Date.now() - (turn.lastEventAt || turn.startedAt),
        });
      }, SSE_KEEPALIVE_MS);
      keepaliveTimer.unref?.();
    }
    const turnMeta = () => ({
      ...turnSnapshot(turn),
      status: turnStatusView(turn),
      timings: turnTimings(turn),
      interactions: turn.interactions.length ? interactionSummaries(turn) : undefined,
    });
    const sendChunk = (delta) => {
      if (closed || res.writableEnded || res.destroyed) return;
      sseSend(res, {
        id,
        object: "chat.completion.chunk",
        created,
        model,
        system_fingerprint: `sygj:${sessionId}`,
        choices: [{ index: 0, delta, finish_reason: null }],
      });
    };
    // 正常结束：finish_reason + usage + sygj 元信息 + [DONE]
    const finish = (finishReason = "stop") => {
      stopKeepalive();
      if (closed || res.writableEnded || res.destroyed) return;
      closed = true;
      turn.listeners.clear();
      sseSend(res, {
        id,
        object: "chat.completion.chunk",
        created,
        model,
        choices: [{ index: 0, delta: {}, finish_reason: finishReason }],
      });
      sseSend(res, {
        id,
        object: "chat.completion.chunk",
        created,
        model,
        choices: [],
        usage: turn.usage,
        sygj: turnMeta(),
      });
      sseSend(res, "[DONE]");
      res.end();
    };
    // 失败结束：按 OpenAI 惯例发 error 事件，不发 finish_reason/usage/[DONE]，
    // 避免客户端把“上游失败”当成“正常回答结束”。
    const finishWithError = (err) => {
      stopKeepalive();
      if (closed || res.writableEnded || res.destroyed) return;
      closed = true;
      turn.listeners.clear();
      sseSend(res, {
        error: {
          message: String(err?.message || "上游失败"),
          type: "sygj_upstream_error",
          code: String(err?.statusCode || 502),
        },
        sygj: turnMeta(),
      });
      res.end();
    };
    // 回放订阅前缓冲的事件：按真实到达顺序（思考与正文交错）推送，不做聚合切片。
    const replayBacklog = () => {
      for (const evt of turn.backlog) {
        if (evt.type === "thought") {
          if (wantThinking) sendChunk({ reasoning_content: evt.text });
        } else if (evt.type === "delta") {
          sendChunk({ content: evt.text });
        }
      }
      turn.backlog.length = 0;
    };
    sendChunk({ role: "assistant", content: "" });
    replayBacklog();
    if (turn.lastStatus) sseComment("status", { status: turn.lastStatus }); // 迟订阅也能看到当前阶段
    if (turn.interactions.length) {
      sseComment("interaction", { interactions: interactionSummaries(turn).filter((i) => i.actionable && !i.answered) });
    }
    const listener = (evt) => {
      if (evt.type === "delta") sendChunk({ content: evt.text });
      else if (evt.type === "thought") {
        if (wantThinking) sendChunk({ reasoning_content: evt.text });
      } else if (evt.type === "status") sseComment("status", { status: evt.status });
      else if (evt.type === "interaction") {
        // 交互出现不结束流：通知客户端去 /sygj/respond，同一条流继续等上游。
        sseComment("interaction", { interactions: interactionSummaries(turn).filter((i) => i.actionable && !i.answered) });
      } else if (evt.type === "end") {
        finish("stop");
      } else if (evt.type === "error") {
        finishWithError(evt.error);
      }
    };
    turn.listeners.add(listener);
    if (turn.done) {
      turn.listeners.delete(listener);
      if (turn.status === "done") finish("stop");
      else finishWithError(turn.error);
    }
    // 客户端提前断开：本轮已无人接收，及时中止上游，别让生意管家空跑。
    // 流式连接只有在真断开时才会走到这里（交互等待期间流是保持打开的），所以 force=true。
    res.on("close", () => {
      stopKeepalive();
      if (closed || res.writableEnded) return;
      closed = true;
      turn.listeners.clear();
      abortUpstreamIfPending(turn, "client_closed", { force: true });
    });
    return;
  }

  try {
    await turn.promise;
  } catch (e) {
    if (e.statusCode === 499 || res.writableEnded) return;
    return json(res, e.statusCode || 504, errBodyWithTurn(e, turn, sessionId), headers);
  }
  const out = {
    id,
    object: "chat.completion",
    created,
    model,
    system_fingerprint: `sygj:${sessionId}`,
    choices: [
      {
        index: 0,
        message: { role: "assistant", content: turn.text },
        finish_reason: "stop",
      },
    ],
    usage: {
      prompt_tokens: turn.usage.prompt_tokens,
      completion_tokens: turn.usage.completion_tokens,
      total_tokens: turn.usage.total_tokens,
    },
    sygj: {
      ...turnSnapshot(turn),
      loop_end_reason: turn.loopEndReason || null,
      latency_ms: Date.now() - turn.startedAt,
      model_reported: turn.model,
      timings: turnTimings(turn),
      thinking: thinkingExcerpt(turn),
      interactions: turn.interactions.length ? interactionSummaries(turn) : undefined,
    },
  };
  json(res, 200, out, { ...headers, "x-sygj-turn": turn.turnId });
}
async function handleNativePrompt(req, res, body) {
  const content = String(body.content || body.prompt || "").trim();
  if (!content) return json(res, 400, errBody("content 不能为空", "invalid_request_error"));
  const sessionId = resolveSessionId(body.session_id || req.headers["x-sygj-session"]);
  if (sessionId === null) {
    return json(res, 400, errBody("session_id 只能包含字母、数字、下划线和连字符，长度 1~64", "invalid_request_error"));
  }
  const history = Array.isArray(body.history)
    ? budgetHistory(
        body.history
          .filter((m) => m && (m.role === "user" || m.role === "assistant") && typeof m.content === "string" && m.content.trim())
          .map((m) => ({ role: m.role, content: m.content }))
          .slice(-40),
        HISTORY_MAX_CHARS,
        HISTORY_ITEM_MAX_CHARS
      )
    : undefined;
  const wait = body.wait !== false;
  const workDir = String(body.work_dir || req.headers["x-sygj-workdir"] || "").trim();
  const turn = await dispatchWithClientGuard(res, sessionId, content, history, workDir, {}, (e) =>
    json(res, e.statusCode || 502, errBodyWithTurn(e, null, sessionId))
  );
  if (!turn) return;
  if (!wait) {
    // 异步模式：响应此刻就结束，之后的 close 是正常收尾，不代表客户端放弃本轮。
    turn.httpWaitReleased = true;
    return json(
      res,
      202,
      { session_id: sessionId, turn_id: turn.turnId, status: "accepted", poll: `/sygj/turn?turn_id=${turn.turnId}` },
      { "x-sygj-session": sessionId, "x-sygj-turn": turn.turnId }
    );
  }
  try {
    await turn.promise;
  } catch (e) {
    if (e.statusCode === 499 || res.writableEnded) return;
    return json(res, e.statusCode || 504, errBodyWithTurn(e, turn, sessionId), { "x-sygj-session": sessionId });
  }
  json(
    res,
    200,
    {
      ...turnSnapshot(turn),
      status: turn.status,
      content: turn.text,
      usage: turn.usage,
      model_reported: turn.model,
      latency_ms: Date.now() - turn.startedAt,
      timings: turnTimings(turn),
      thinking: thinkingExcerpt(turn),
      interactions: turn.interactions.length ? interactionSummaries(turn) : undefined,
    },
    { "x-sygj-session": sessionId, "x-sygj-turn": turn.turnId }
  );
}
/**
 * 跨域策略：默认只放行无 Origin 的本机客户端（curl / SDK / 其他 agent）。
 * 浏览器页面带 Origin 一律拒绝——本服务无 token 时能读到响应就等于接管了生意管家。
 * 需要网页调用时显式设置 SYGJ_ALLOW_ORIGIN=http://localhost:5173（可用逗号分隔多个）。
 */
function originAllowed(origin) {
  if (!origin) return true;
  return ALLOWED_ORIGINS.includes(origin);
}

function applyCors(req, res) {
  const origin = req.headers.origin;
  if (!origin || !originAllowed(origin)) return;
  res.setHeader("access-control-allow-origin", origin);
  res.setHeader("vary", "origin");
  res.setHeader("access-control-allow-headers", "authorization, content-type, x-api-key, x-sygj-session");
  res.setHeader("access-control-allow-methods", "GET, POST, OPTIONS");
}
const server = http.createServer(async (req, res) => {
  const origin = req.headers.origin;
  applyCors(req, res);

  // Host 校验：挡 DNS rebinding（攻击者域名解析到 127.0.0.1 后，浏览器同源读响应）。
  const host = String(req.headers.host || "").toLowerCase();
  const hostOk =
    host === `127.0.0.1:${PORT}` || host === `localhost:${PORT}` || host === `[::1]:${PORT}`;
  if (!hostOk) {
    json(res, 403, errBody(`不允许的 Host: ${host}（只接受 127.0.0.1/localhost）`, "forbidden"));
    return;
  }
  // Fetch Metadata：跨站发起的请求（含 <img>/no-cors GET）一律拒绝。
  // 浏览器对跨站子资源通常不发 Origin，但会发 Sec-Fetch-Site，这是比 Origin 更可靠的边界。
  const site = String(req.headers["sec-fetch-site"] || "");
  // 显式白名单 Origin 是文档承诺的网页调用入口：cross-site 仅在 Origin 缺失或不在白名单时拒绝；
  // 无 Origin 的跨站子资源请求（<img>/no-cors）仍被挡。
  const originWhitelisted = !!origin && originAllowed(origin);
  if (site === "cross-site" && !originWhitelisted) {
    json(res, 403, errBody("拒绝跨站请求（Sec-Fetch-Site: cross-site）", "forbidden"));
    return;
  }

  if (req.method === "OPTIONS") {
    if (!originAllowed(origin)) {
      res.writeHead(403);
      res.end();
      return;
    }
    res.writeHead(204);
    res.end();
    return;
  }
  if (!originAllowed(origin)) {
    json(res, 403, errBody(`不允许的 Origin: ${origin}（如确需网页调用，设置 SYGJ_ALLOW_ORIGIN）`, "forbidden"));
    return;
  }

  // 畸形 Host/URL 会让 new URL 抛异常；不在 try 里会变成 no-response 的挂死请求。
  let url;
  try {
    url = new URL(req.url || "/", `http://${host || "127.0.0.1"}`);
  } catch {
    json(res, 400, errBody("非法请求 URL", "invalid_request_error"));
    return;
  }
  const path = url.pathname;

  // 健康检查：只读缓存状态、不触发 CDP 连接/重连；未鉴权不暴露 pid、会话等内部信息。
  if (path === "/health" || path === "/sygj/health") {
    const app = page.status();
    const ok = !!(app.connected && page.bridgeVerified);
    return json(res, ok ? 200 : 503, {
      ok,
      service: APP_NAME,
      cdp: { connected: !!app.connected },
    });
  }

  if (!checkAuth(req)) return json(res, 401, errBody("Unauthorized", "invalid_api_key"));

  try {
    // 完整诊断（pid/活跃轮次/配置）：需要鉴权（设置 token 后必须带），只读缓存状态不阻塞。
    if (req.method === "GET" && path === "/sygj/status") {
      const app = page.status();
      const ok = !!(app.connected && page.bridgeVerified);
      return json(res, ok ? 200 : 503, {
        ok,
        service: APP_NAME,
        pid: process.pid,
        cdp: { host: CDP_HOST, port: CDP_PORT, connected: app.connected, page: app.page },
        active_turns: [...turns.keys()],
        draining_sessions: [...draining.keys()],
        auto_approve: AUTO_APPROVE,
        timeout_ms: TIMEOUT_MS,
        interaction_timeout_ms: INTERACTION_TIMEOUT_MS,
        debug_endpoints: DEBUG_ENDPOINTS,
      });
    }
    if (req.method === "GET" && (path === "/v1/models" || path === "/models")) {
      // 真实目录（云端拉取）；拉不到时退回内置兜底表。
      // 先确保 CDP 就绪，否则启动瞬间的请求会拿到 fallback 且污染缓存。
      await page.ensureBridge().catch(() => {});
      const catalog = await page.getModelCatalog().catch(() => null);
      const visible = (catalog?.groups || []).filter((g) => !g.internal).flatMap((g) =>
        g.models.map((m) => ({ ...m, group: g.group }))
      );
      const list = visible.length
        ? visible
        : FALLBACK_MODELS.map((m) => ({ id: m.id, displayName: m.label, group: null }));
      const seen = new Set();
      // 富字段用下划线命名，避免与某些客户端的同名解析冲突。
      const enrich = (m) => ({
        context_window: m.contextWindow ?? null,
        max_tokens: m.maxTokens ?? null,
        fallback_model: m.fallbackModel ?? null,
        credit_multiplier: m.creditMultiplier ?? null,
        badge_text: m.badgeText ?? null,
        badge_color: m.badgeColor ?? null,
        group: m.group ?? null,
        legacy_binding_ids: m.legacyBindingIds ?? [],
        selection_alias_ids: m.selectionAliasIds ?? [],
        enabled: m.enabled ?? null,
      });
      return json(res, 200, {
        object: "list",
        data: list
          .filter((m) => (seen.has(m.id) ? false : seen.add(m.id)))
          .map((m) => ({
            id: m.id,
            object: "model",
            created: 1730000000,
            owned_by: "sygj2api",
            description: m.group ? `${m.displayName}（${m.group}）` : m.displayName,
            ...enrich(m),
          })),
        sygj: {
          source: catalog ? "catalog" : "fallback",
          default_model_id: catalog?.defaultModelId ?? null,
          fetched_at: catalog?.fetchedAt ?? null,
          note:
            "model 参数当前仅回显；实际模型由生意管家当前选择决定。id 是平台抽象 id，" +
            "真实型号见 legacy_binding_ids（如 flagship ← glm-5.3/glm-5/glm-5.1），" +
            "映射由服务端决定，网关无法确认当前指向哪个版本。",
        },
      });
    }
    // 调试：完整模型目录（含内部辅助/审批模型分组）。
    if (DEBUG_ENDPOINTS && req.method === "GET" && path === "/sygj/models") {
      await page.ensureBridge().catch(() => {});
      const catalog = await page.getModelCatalog().catch(() => null);
      return json(res, catalog ? 200 : 503, { ok: !!catalog, catalog });
    }
    if (req.method === "POST" && path === "/v1/chat/completions") {
      const body = await readBody(req);
      return await handleChatCompletions(req, res, body);
    }
    if (req.method === "POST" && (path === "/sygj/prompt" || path === "/v1/sygj/prompt")) {
      const body = await readBody(req);
      return await handleNativePrompt(req, res, body);
    }
    // 轮次列表：活跃 + 最近完成。用于发现交互等待中的轮次。
    if (req.method === "GET" && path === "/sygj/turns") {
      const active = [...turns.values()].map((t) => turnView(t));
      const recent = [...finishedTurns.values()].map((t) => ({
        session_id: t.session_id,
        turn_id: t.turn_id,
        status: t.status,
        text_len: (t.text || "").length,
        interactions: t.interactions,
        error: t.error,
        ended_at: t.ended_at,
        latency_ms: t.latency_ms,
      }));
      return json(res, 200, { active, recent });
    }
    // 轮次详情：?turn_id=xxx 精确定位某一轮；?session_id=xxx 取该 session 最新一轮。
    if (req.method === "GET" && path === "/sygj/turn") {
      const turnId = String(url.searchParams.get("turn_id") || "").trim();
      if (turnId) {
        for (const t of turns.values()) if (t.turnId === turnId) return json(res, 200, turnView(t));
        const fin = finishedTurns.get(turnId);
        if (fin) return json(res, 200, fin);
        return json(res, 404, errBody(`没有找到 turn_id=${turnId} 的轮次`, "not_found_error"));
      }
      const sid = String(url.searchParams.get("session_id") || req.headers["x-sygj-session"] || "").trim();
      if (!sid) return json(res, 400, errBody("session_id 或 turn_id 不能为空", "invalid_request_error"));
      const active = turns.get(sid);
      if (active) return json(res, 200, turnView(active));
      const finId = finishedBySession.get(sid);
      const fin = finId ? finishedTurns.get(finId) : null;
      if (fin) return json(res, 200, fin);
      return json(res, 404, errBody(`没有找到 session ${sid} 的活跃或最近轮次`, "not_found_error"));
    }
    // 应答交互：userQuestion（text/answers）、permission（granted）、各类 select（selected/skip）、
    // planApproval/batchJobApproval（approved/feedback）。
    if (req.method === "POST" && path === "/sygj/respond") {
      const body = await readBody(req);
      const sid = String(body.session_id || req.headers["x-sygj-session"] || "").trim();
      if (!sid) return json(res, 400, errBody("session_id 不能为空", "invalid_request_error"));
      const turn = turns.get(sid);
      // turn_id 是可选的乐观锁：传了就必须与当前活跃轮次一致，否则应答会落到另一个轮次上。
      const wantTurnId = String(body.turn_id || "").trim();
      if (turn && !turn.done && wantTurnId && wantTurnId !== turn.turnId) {
        return json(res, 409, {
          error: {
            message: `turn_id=${wantTurnId} 与当前活跃轮次不一致（当前 ${turn.turnId}），可能已换轮`,
            type: "conflict",
            code: "409",
            param: null,
          },
          sygj: { turn_id: turn.turnId, request_id: null },
        });
      }
      if (!turn || turn.done) {
        const finId = finishedBySession.get(sid);
        const fin = finId ? finishedTurns.get(finId) : null;
        return json(
          res,
          409,
          errBody(fin ? `轮次已结束（${fin.status}），无需应答` : "没有活跃轮次可应答", "conflict")
        );
      }
      // 布尔类参数必须是 JSON boolean：!!"false" === true，字符串会把“拒绝”静默变成“批准”。
      for (const k of ["granted", "approved", "skip"]) {
        if (body[k] !== undefined && typeof body[k] !== "boolean") {
          return json(res, 400, errBody(`${k} 必须是 JSON 布尔值（true/false）`, "invalid_request_error"));
        }
      }
      const requestId = String(body.request_id || "").trim();
      const target = requestId
        ? turn.interactions.find((i) => i.requestId === requestId && i.actionable)
        : pendingInteractions(turn)[0];
      if (!target) {
        return json(res, 404, errBody(requestId ? `未找到可应答交互 ${requestId}` : "该轮次没有待应答的交互", "not_found_error"));
      }
      // 幂等：已应答/应答中的请求不允许再次打到上游（对权限类是重复授权）。
      if (target.answered) {
        return json(res, 409, {
          error: { message: `交互 ${target.requestId} 已应答`, type: "conflict", code: "409", param: null },
          sygj: { turn_id: turn.turnId, request_id: target.requestId, answered: true, answer: target.answer ?? null },
        });
      }
      if (target.state === "responding") {
        return json(res, 409, errBody(`交互 ${target.requestId} 正在应答中，请勿重复提交`, "conflict"));
      }
      const invalidPayload = respondPayloadError(target.kind, body);
      if (invalidPayload) return json(res, 400, errBody(invalidPayload, "invalid_request_error"));
      const payload = {};
      if (body.text !== undefined) payload.text = String(body.text);
      if (body.answers && typeof body.answers === "object" && !Array.isArray(body.answers)) payload.answers = body.answers;
      // renderer 契约：answers 以「问题文本」为 key。调用方只传 text 时用交互里的问题文本补 key。
      if (target.kind === "userQuestion" && payload.text !== undefined && !payload.answers) {
        payload.questionKey = target.question || "question";
      }
      if (body.granted !== undefined) payload.granted = body.granted;
      if (body.approved !== undefined) payload.approved = body.approved;
      if (body.feedback !== undefined) payload.feedback = String(body.feedback);
      if (Array.isArray(body.selected)) payload.selected = body.selected;
      if (Array.isArray(body.files)) payload.files = body.files;
      if (body.skip !== undefined) payload.skip = body.skip;
      const answer =
        body.text ?? body.answers ?? (body.granted ?? body.approved ?? (body.skip ? "skip" : body.selected ?? null));

      const ctx = { sessionId: sid, sandboxId: target.sandboxId, agentCode: target.agentCode };
      // 状态机：pending → responding → answered。先落“已应答”快照再 await：
      // 上游恢复可能快于 await 返回（sessionEnd 随即到达），归档快照必须已含应答；
      // 同时用 state="responding" 挡住并发重复提交，失败时再回滚（不会留下假成功）。
      const commit = (entry, value) => {
        entry.answered = true;
        entry.state = "answered";
        entry.answer = value;
      };
      const rollback = (entry) => {
        entry.answered = false;
        entry.state = "pending";
        entry.answer = null;
      };
      commit(target, answer);
      let result = await page.respondInteraction(target.kind, target.requestId, payload, ctx);
      let usedAlt = null;
      if (result !== "ok") {
        rollback(target);
        // 权限常成对出现：原始 permissionReview 的 UUID + 派生 request.permission 的 perm-N。
        // 上游只认派生 id。回退必须限定“同一个权限”，否则两个不同工具的待批权限会被交叉批准。
        if (target.kind === "permission") {
          const alt = pendingInteractions(turn).find(
            (i) => i.kind === "permission" && i.requestId !== target.requestId && samePermissionTarget(i, target)
          );
          if (alt) {
            commit(alt, answer);
            result = await page.respondInteraction(alt.kind, alt.requestId, payload, ctx);
            if (result === "ok") {
              usedAlt = alt;
              target.state = "answered";
              target.answered = true;
              target.answer = `settled_via_${alt.requestId}`;
              log("权限应答改用派生 id 成功:", sid, target.requestId, "→", alt.requestId);
            } else {
              rollback(alt);
            }
          }
        }
      } else {
        commit(target, answer);
      }
      const ok = result === "ok";
      if (ok) {
        afterInteractionSettled(turn);
        log("已应答交互:", sid, target.kind, usedAlt ? usedAlt.requestId : target.requestId, JSON.stringify(answer).slice(0, 80));
      }
      return json(res, ok ? 200 : 502, {
        ok,
        kind: target.kind,
        request_id: usedAlt ? usedAlt.requestId : target.requestId,
        result,
        turn: turnView(turn),
      });
    }
    if (DEBUG_ENDPOINTS && req.method === "GET" && path === "/sygj/targets") {
      const res2 = await fetch(`http://${CDP_HOST}:${CDP_PORT}/json/list`, { signal: AbortSignal.timeout(4000) });
      return json(res, 200, await res2.json());
    }
    // 调试用：在生意管家页面里执行一段 JS（仅本机）。便于不依赖 shell 排查/校准。
    // 等价于“本机任意代码执行”，默认关闭；SYGJ_DEBUG=1 且必须带 token 才能用。
    if (DEBUG_ENDPOINTS && req.method === "POST" && path === "/sygj/eval") {
      if (!API_TOKEN) {
        return json(res, 403, errBody("调试端点要求设置 SYGJ_API_TOKEN 后才可用", "forbidden"));
      }
      const body = await readBody(req);
      const expr = String(body.expr ?? body.expression ?? "");
      if (!expr) return json(res, 400, errBody("expr 不能为空", "invalid_request_error"));
      if (expr.length > 20000) return json(res, 400, errBody("expr 过长（>20000）", "invalid_request_error"));
      try {
        await page.ensureBridge();
        const result = await page.evaluate(expr, 30000);
        return json(res, 200, { ok: true, result });
      } catch (e) {
        return json(res, 200, { ok: false, error: e.message });
      }
    }
    // 调试用：把生意管家窗口截图写到磁盘（用 read_image 查看），不依赖 shell。
    if (DEBUG_ENDPOINTS && req.method === "POST" && path === "/sygj/shot") {
      if (!API_TOKEN) {
        return json(res, 403, errBody("调试端点要求设置 SYGJ_API_TOKEN 后才可用", "forbidden"));
      }
      const body = await readBody(req);
      const file = String(body.file ?? "shot.png");
      // 只允许纯文件名 + .png：既防目录穿越，也防用 PNG 字节覆盖源码（file=server.mjs）。
      if (!/^[A-Za-z0-9_-]{1,64}\.png$/.test(file)) {
        return json(res, 400, errBody("file 只能是 [A-Za-z0-9_-]{1,64}.png 形式的文件名", "invalid_request_error"));
      }
      try {
        await page.ensure();
        const r = await page.send("Page.captureScreenshot", { format: "png", captureBeyondViewport: false }, 20000);
        const buf = Buffer.from(r.data, "base64");
        const dir = path.resolve(SHOT_DIR);
        await fs.mkdir(dir, { recursive: true });
        const full = path.join(dir, file);
        await fs.writeFile(full, buf);
        return json(res, 200, { ok: true, file: full, bytes: buf.length });
      } catch (e) {
        return json(res, 500, { ok: false, error: e.message });
      }
    }
    // 调试用：不经过 HTTP 客户端，直接在本服务内跑一轮完整对话（验证链路是否通）。
    if (DEBUG_ENDPOINTS && req.method === "POST" && path === "/sygj/selftest") {
      if (!API_TOKEN) {
        return json(res, 403, errBody("调试端点要求设置 SYGJ_API_TOKEN 后才可用", "forbidden"));
      }
      const body = await readBody(req);
      const prompt = String(body.prompt || "用一句话介绍你自己");
      const sessionId = resolveSessionId(body.session_id);
      if (sessionId === null) return json(res, 400, errBody("session_id 非法", "invalid_request_error"));
      const t0 = Date.now();
      const turn = await dispatchWithClientGuard(res, sessionId, prompt, undefined, "", {}, (e) =>
        json(res, 502, { ok: false, stage: "dispatch", error: e.message, session_id: sessionId })
      );
      if (!turn) return;
      try {
        await turn.promise;
      } catch (e) {
        return json(res, 504, {
          ok: false,
          stage: "wait",
          error: e.message,
          session_id: sessionId,
          turn_id: turn.turnId,
          interactions: interactionSummaries(turn).filter((i) => i.actionable && !i.answered),
        });
      }
      return json(res, 200, {
        ok: true,
        session_id: sessionId,
        turn_id: turn.turnId,
        run_id: turn.runId,
        trace_id: turn.upstreamTraceId || turn.traceId,
        content: turn.text,
        usage: turn.usage,
        loop_end_reason: turn.loopEndReason || null,
        latency_ms: Date.now() - t0,
      });
    }
    return json(res, 404, errBody(`未知路由: ${req.method} ${path}`, "not_found_error"));
  } catch (e) {
    log("请求处理失败:", e.message);
    if (!res.headersSent) json(res, e.statusCode || 500, errBody(e.message, "internal_error"));
    else if (!res.writableEnded) res.end();
  }
});

  return server;
}
