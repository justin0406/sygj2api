// e2e.mjs — 离线端到端测试：用假 CDP 服务端冒充生意管家，验证网关全链路。
// 不需要真实 AgentHub、不需要网络。用法：node test/e2e.mjs
//
// 覆盖：非流式聚合、SSE 不丢分片、history 透传、同 session 连发、并发 409、客户端断开取消上游。
import http from "node:http";
import crypto from "node:crypto";
import { spawn } from "node:child_process";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { createChecker, freePort, waitPort, sseCollect, sleep } from "./_helpers.mjs";

const HERE = path.dirname(fileURLToPath(import.meta.url));
const ROOT = path.resolve(HERE, "..");

// ------------------------- 极简 WebSocket 服务端 -------------------------
function wsFrame(str) {
  const payload = Buffer.from(str, "utf8");
  const len = payload.length;
  let header;
  if (len < 126) {
    header = Buffer.from([0x81, len]);
  } else if (len < 65536) {
    header = Buffer.alloc(4);
    header[0] = 0x81;
    header[1] = 126;
    header.writeUInt16BE(len, 2);
  } else {
    header = Buffer.alloc(10);
    header[0] = 0x81;
    header[1] = 127;
    header.writeBigUInt64BE(BigInt(len), 2);
  }
  return Buffer.concat([header, payload]);
}

function attachWs(socket, onMessage) {
  let buf = Buffer.alloc(0);
  socket.on("data", (chunk) => {
    buf = Buffer.concat([buf, chunk]);
    for (;;) {
      if (buf.length < 2) return;
      const b0 = buf[0];
      const b1 = buf[1];
      const opcode = b0 & 0x0f;
      const masked = (b1 & 0x80) !== 0;
      let len = b1 & 0x7f;
      let off = 2;
      if (len === 126) {
        if (buf.length < 4) return;
        len = buf.readUInt16BE(2);
        off = 4;
      } else if (len === 127) {
        if (buf.length < 10) return;
        len = Number(buf.readBigUInt64BE(2));
        off = 10;
      }
      const maskLen = masked ? 4 : 0;
      if (buf.length < off + maskLen + len) return;
      let payload = buf.subarray(off + maskLen, off + maskLen + len);
      if (masked) {
        const mask = buf.subarray(off, off + 4);
        payload = Buffer.from(payload.map((b, i) => b ^ mask[i % 4]));
      }
      buf = buf.subarray(off + maskLen + len);
      if (opcode === 8) {
        socket.end();
        return;
      }
      if (opcode === 1) onMessage(payload.toString("utf8"));
    }
  });
}

// --------------------------- 假 CDP / 假生意管家 ---------------------------
const mock = {
  sockets: new Set(),
  prompts: [], // { sessionId, content, history }
  cancels: [], // { sessionId, reason, actor }
  responds: [], // 交互应答记录
  reply: "", // 由测试指定：脚本化回复（| 分隔增量）
  think: "", // 由测试指定：思考分片（| 分隔）
  endDelayMs: 0, // >0 时延迟推送 sessionEnd，用于测「客户端断开时本轮仍在跑」
  globalWorkDir: "D:\\mock-workdir", // 页面 config.get().workDir 的假值
  ask: null, // { requestId, question, options, kind? } 非空时推交互且挂起 sessionEnd（kind=permission 推 permissionReview）
  askSession: null,
  // 模拟页面侧桥状态（server.mjs 的 ensureBridge 三段式探测依赖这些变量）
  bridge: { installed: false, version: null, hasBinding: true, hasApi: true },
  rejectPrompt: null, // 非空时 session.prompt 返回该 status（测派发失败归档）
  autoAnswerSeen: [], // 自动应答记录
  traceId: null, // 非空时 sessionStart 用这个 traceId（模拟上游自造 trace）
  injectStale: null, // { text, loopEndReason, delayMs }：模拟旧轮迟到事件串入新轮
  closeOnPrompt: null, // true 时在 prompt accepted 后立刻断开 CDP（模拟应用退出/页面刷新）
  pageGone: false, // true 时页面没有可用的 electronAPI（模拟停在登录页）
  toolSilentMs: 0, // >0 时模拟「工具执行期间上游完全静默」这么久
  silentWithToolCall: true, // false 时静默期不发 toolCall（对照组：纯静默，应被常规超时杀掉）
  slowChunks: null, // { parts: string[], intervalMs: number, end: boolean } 按间隔慢速推送 messageChunk；end=false 时不发 sessionEnd
  userQuestionFailures: 0, // >0 时下一次 respondUserQuestion 返回 {success:false}（模拟自动应答被上游拒绝）
  suppressEndSessions: new Set(), // 这些 session 的延迟 sessionEnd 被抑制（SY-13 取消用例：由测试手动注入终态）
  cancelResult: null, // 非空时 session.cancel 的 evaluate 返回该值（如 "err:..." 模拟取消未确认）
};

const WS_PATH = "/devtools/page/mock-1";

const cdpServer = http.createServer((req, res) => {
  if (req.url.startsWith("/json/list")) {
    const wsPort = cdpServer.address().port;
    const body = JSON.stringify([
      {
        type: "page",
        id: "mock-1",
        title: "生意管家（mock）",
        url: "sygj://sygj.taobao.com/chat/mock",
        webSocketDebuggerUrl: `ws://127.0.0.1:${wsPort}${WS_PATH}`,
      },
    ]);
    res.writeHead(200, { "content-type": "application/json" });
    res.end(body);
    return;
  }
  res.writeHead(404);
  res.end();
});

cdpServer.on("upgrade", (req, socket) => {
  const key = req.headers["sec-websocket-key"];
  const accept = crypto
    .createHash("sha1")
    .update(key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11")
    .digest("base64");
  socket.write(
    `HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n` +
      `Sec-WebSocket-Accept: ${accept}\r\n\r\n`
  );
  const send = (obj) => {
    if (!socket.destroyed) socket.write(wsFrame(JSON.stringify(obj)));
  };
  mock.sockets.add(send);
  socket.on("close", () => mock.sockets.delete(send));
  socket.on("error", () => mock.sockets.delete(send));

  const notify = (method, params) => {
    const payload = JSON.stringify({ m: method, p: JSON.stringify(params) });
    for (const s of mock.sockets) s({ method: "Runtime.bindingCalled", params: { name: "__sygjBridge", payload } });
  };

  attachWs(socket, (text) => {
    let msg;
    try {
      msg = JSON.parse(text);
    } catch {
      return;
    }
    if (msg.id == null) return;
    const explicit = (value) => send({ id: msg.id, result: { result: { type: typeof value === "string" ? "string" : "boolean", value } } });
    const { method, params } = msg;
    if (method === "Runtime.enable" || method === "Runtime.addBinding") return send({ id: msg.id, result: {} });
    if (method !== "Runtime.evaluate") return send({ id: msg.id, result: {} });

    const expr = String(params?.expression || "");

    // 调试端点测试用：回显平凡表达式（真实页面里由 JS 引擎求值）。
    if (expr.trim() === "1+1") return explicit(2);

    // === 页面侧桥状态机（对应 server.mjs 的 ensureBridge / _installBridge） ===
    // 桥版本号从表达式里读，避免 server.mjs bump 版本后 mock 硬编码失配（会表现为每次都“重装”）。
    const bridgeVer = /__sygjBridgeVersion === "([^"]+)"/.exec(expr)?.[1] || mock.bridge.version || "unknown";
    // 注意匹配顺序：第 4 步表达式是第 1 步的子串，必须先匹配更精确的第 1 步。
    // 1) ensureBridge 首检：... === true && __sygjBridgeVersion === "<ver>" && !!window.electronAPI?.agent?.send
    if (expr.includes("window.__sygjBridgeInstalled === true") && expr.includes("?.agent?.send")) {
      return explicit(mock.bridge.installed && mock.bridge.version === bridgeVer && mock.bridge.hasApi);
    }
    // 4) 重连后末检：只有 installed + version（不含 agent.send），放在第 1 步之后避免被抢
    if (expr.includes("window.__sygjBridgeInstalled === true") && expr.includes("__sygjBridgeVersion ===")) {
      return explicit(mock.bridge.installed && mock.bridge.version === bridgeVer);
    }
    // 2) 重装可行性探测：typeof window.__sygjBridge === 'function' && !!window.electronAPI?.agent?.onNotification
    if (expr.includes("typeof window.__sygjBridge === 'function'")) {
      return explicit(mock.bridge.hasBinding && mock.bridge.hasApi);
    }
    // 3) 安装桥：_installBridge 的 IIFE（含 __sygjBridgeVersion = BRIDGE_VERSION）
    if (expr.includes("window.__sygjBridgeVersion = BRIDGE_VERSION")) {
      if (!mock.bridge.hasApi) return explicit("no-agent-api");
      if (!mock.bridge.hasBinding) return explicit("no-binding");
      const stale = mock.bridge.installed;
      mock.bridge.installed = true;
      mock.bridge.version = bridgeVer;
      mock.bridgeInstalls = (mock.bridgeInstalls || 0) + 1;
      return explicit(stale ? "reinstalled" : "installed");
    }

    // config.get().workDir
    if (expr.includes("window.electronAPI.config.get()")) return explicit(mock.globalWorkDir);

    // 模型目录（mtop）
    if (expr.includes("mtop.taobao.next.gateway.model.config.get")) {
      const result = {
        defaultModelId: "balanced",
        internalRoutes: [
          { displayName: "平台内部辅助模型", modelPattern: "qwen*", models: [{ id: "internal-general", name: "内部辅助", contextWindow: 500000 }] },
        ],
        routes: [
          { displayName: "通义千问", modelPattern: "qwen*", models: [
            { id: "balanced", displayName: "均衡", contextWindow: 500000, sortOrder: 0 },
            { id: "advanced", displayName: "Qwen3.8-Max", contextWindow: 500000, fallbackModel: "balanced", sortOrder: 3 },
          ] },
          { displayName: "智谱 GLM", modelPattern: "glm*", models: [
            {
              id: "flagship",
              name: "旗舰",
              description: "处理复杂任务，不支持图像理解",
              contextWindow: 256000,
              defaultParams: { maxTokens: 64000 },
              fallbackModel: "balanced",
              sortOrder: 2,
              creditMultiplier: 2.4,
              badgeText: "订阅专享",
              badgeColor: "#007AFF",
              legacyBindingIds: ["glm-5.3", "glm-5", "glm-5.1"],
              selectionAliasIds: ["extreme"],
            },
          ] },
        ],
      };
      return explicit(JSON.stringify({ success: true, data: { data: { result } } }));
    }

    // session.cancel
    if (expr.includes('agent.send("session.cancel"')) {
      const m = /"session\.cancel",\s*(\{.*?\})\)\.then/s.exec(expr);
      mock.cancels.push(m ? JSON.parse(m[1]) : { unparsed: expr.slice(0, 120) });
      return explicit(mock.cancelResult || "ok");
    }

    // session.prompt
    if (expr.includes('agent.send("session.prompt"')) {
      const m = /"session\.prompt",\s*(\{.*\})\)\.then/s.exec(expr);
      const promptParams = m ? JSON.parse(m[1]) : {};
      mock.prompts.push(promptParams);
      const sid = promptParams.sessionId;
      if (mock.rejectPrompt) {
        return explicit(JSON.stringify({ ok: true, result: { status: mock.rejectPrompt, reason: "mock_reject" } }));
      }
      explicit(JSON.stringify({ ok: true, result: { status: "accepted" } }));
      if (mock.closeOnPrompt) {
        // 模拟生意管家退出：不再有任何事件，连接直接消失。
        mock.closeOnPrompt = null;
        setTimeout(() => {
          for (const s of [...mock.sockets]) s({ method: "Inspector.detached", params: {} });
          setTimeout(() => socket.end(), 10);
        }, 20);
        return;
      }

      // 立刻推送事件（制造「订阅前已产生分片」的竞态）；endDelayMs>0 时延迟 sessionEnd
      const push = (m, p) => notify(m, { sessionId: sid, ...p });
      // traceId 可被测试覆盖：默认不回显网关传入的 traceId（与“上游自造 trace”等价）。
      push("update.sessionStart", { runId: "turn_mock", traceId: mock.traceId ?? "trace_mock" });
      push("update.processingStatus", { detail: "正在检索可用技能...", phase: "thinking" });
      const finish = () => {
        if (mock.suppressEndSessions.has(sid)) return;
        push("update.tokenUsage", { model: "advanced", promptTokens: 10, completionTokens: 5, totalTokens: 15 });
        push("update.sessionEnd", { loopEndReason: "final_answer", iterationCount: 1, skills: [] });
      };
      if (mock.slowChunks) {
        // 慢速分片：用于验证滚动静默超时 watchdog（事件跨过 TIMEOUT_MS 仍存活 / 停止事件后按时超时）
        const slow = mock.slowChunks;
        let idx = 0;
        const tick = () => {
          if (idx >= slow.parts.length) {
            if (slow.end) finish();
            return;
          }
          push("update.messageChunk", { content: slow.parts[idx++] });
          setTimeout(tick, slow.intervalMs);
        };
        setTimeout(tick, slow.intervalMs);
        return;
      }
      for (const part of (mock.think || "").split("|")) {
        if (part) push("update.thoughtChunk", { content: part, attemptId: "att-1" });
      }
      for (const part of mock.reply.split("|")) push("update.messageChunk", { content: part });
      // 工具静默：复刻实测的真实时序 —— 工具执行期间上游完全不发事件。
      // 用于验证「工具期用 TOOL_TIMEOUT_MS，不被常规静默超时误杀」。
      if (mock.toolSilentMs > 0) {
        const silence = mock.toolSilentMs;
        const withToolCall = mock.silentWithToolCall !== false;
        if (withToolCall) push("update.toolCall", { toolCall: { name: "bash", status: "running" } });
        setTimeout(() => {
          if (withToolCall) push("update.toolCallResult", { toolCall: { name: "bash" } });
          finish();
        }, silence);
        return;
      }
      // 跨轮污染：模拟“旧轮取消在途，旧轮尾部事件迟到”到达新轮次。
      if (mock.injectStale) {
        const stale = mock.injectStale;
        mock.injectStale = null;
        setTimeout(() => {
          notify("update.messageChunk", { sessionId: sid, content: stale.text ?? "STALE" });
          notify("update.sessionEnd", { sessionId: sid, loopEndReason: stale.loopEndReason ?? "stale_end" });
        }, stale.delayMs ?? 30);
      }
      if (mock.ask) {
        const a = mock.ask;
        if (a.kind === "permission") {
          // 复刻真实流程：原始 permissionReview(UUID) + 派生 request.permission(perm-N) 成对到达
          push("update.permissionReview", {
            requestId: a.requestId,
            tool: "read",
            toolParams: { path: "D:\\outside\\file.txt" },
          });
          push("request.permission", {
            requestId: a.derivedRequestId,
            toolName: "read",
            toolParams: { file_path: "D:\\outside\\file.txt" },
          });
        } else if (a.kind === "planApproval") {
          push("update.planApprovalRequest", { requestId: a.requestId, tool: "bash" });
        } else if (a.kind === "batchJobApproval") {
          push("update.batchJobApprovalRequest", { requestId: a.requestId, tool: "bash" });
        } else if (a.kind === "productSelect") {
          push("update.productSelectRequest", { requestId: a.requestId });
        } else if (a.kind === "fileSelect") {
          push("update.fileSelectRequest", { requestId: a.requestId });
        } else {
          push("update.userQuestion", {
            requestId: a.requestId,
            questions: [{ question: a.question, options: a.options }],
          });
        }
        mock.askSession = sid; // 应答后再收尾
      } else if (mock.endDelayMs > 0) setTimeout(finish, mock.endDelayMs);
      else finish();
      return;
    }
    // 交互应答（page.respondInteraction 生成的 evaluate）
    if (expr.includes("agent.respondUserQuestion(")) {
      mock.responds.push({ kind: "userQuestion", expr });
      if (mock.userQuestionFailures > 0) {
        mock.userQuestionFailures--;
        return explicit({ success: false });
      }
      if (mock.askSession) {
        const sid = mock.askSession;
        notify("update.sessionEnd", { sessionId: sid, loopEndReason: "final_answer", iterationCount: 1, skills: [] });
        mock.askSession = null;
      }
      return explicit("ok");
    }
    if (expr.includes("agent.respondPermission(")) {
      mock.responds.push({ kind: "permission", expr });
      mock.permCalls = (mock.permCalls || 0) + 1;
      if (mock.failFirstPermission && mock.permCalls === 1) {
        // 复刻真实行为：原始 UUID 已失效，agent-core 返回 {success:false}（resolved 而非 reject）
        return explicit({ success: false });
      }
      if (mock.askSession) {
        const sid = mock.askSession;
        notify("update.sessionEnd", { sessionId: sid, loopEndReason: "final_answer", iterationCount: 1, skills: [] });
        mock.askSession = null;
      }
      return explicit("ok");
    }
    const genericRespond = /agent\.(respondPlanApproval|respondBatchJobApproval|respondProductSelect|respondImageSelect|respondVideoSelect|respondFileSelect)\(/.exec(expr)?.[1];
    if (genericRespond) {
      const kindMap = {
        respondPlanApproval: "planApproval",
        respondBatchJobApproval: "batchJobApproval",
        respondProductSelect: "productSelect",
        respondImageSelect: "imageSelect",
        respondVideoSelect: "videoSelect",
        respondFileSelect: "fileSelect",
      };
      mock.responds.push({ kind: kindMap[genericRespond], expr });
      if (mock.askSession) {
        const sid = mock.askSession;
        notify("update.sessionEnd", { sessionId: sid, loopEndReason: "final_answer", iterationCount: 1, skills: [] });
        mock.askSession = null;
      }
      return explicit("ok");
    }
    return send({ id: msg.id, result: { result: { value: null } } });
  });
});

/** 测试直接向所有已连接网关广播一条桥通知（模拟取消后旧轮迟到事件/终态；不经过 mock fit）。 */
function pushNotify(method, params) {
  const payload = JSON.stringify({ m: method, p: JSON.stringify(params) });
  for (const s of mock.sockets) s({ method: "Runtime.bindingCalled", params: { name: "__sygjBridge", payload } });
}

// ------------------------------- 测试工具 -------------------------------
// check/freePort/waitPort/sseCollect/sleep 已收敛到 test/_helpers.mjs（与 live 系共享）。
const { check, state } = createChecker();

/** 用原始 http 请求发一个自定义 Host 头（fetch 不允许改写 Host）。 */
function rawRequestStatus({ port, path: p, method = "GET", headers = {} }) {
  return new Promise((resolve) => {
    const r = http.request({ host: "127.0.0.1", port, path: p, method, headers }, (res) => {
      res.resume();
      res.on("end", () => resolve(res.statusCode));
    });
    r.on("error", () => resolve(0));
    r.end();
  });
}
// -------------------------------- 主流程 --------------------------------
await new Promise((r) => cdpServer.listen(0, "127.0.0.1", r));
const cdpPort = cdpServer.address().port;

const PORT = await freePort();
const server = spawn(process.execPath, [path.join(ROOT, "server.mjs"), "--port", String(PORT)], {
  cwd: ROOT,
  stdio: ["ignore", "pipe", "pipe"],
  env: {
    ...process.env,
    SYGJ_CDP_PORT: String(cdpPort),
    SYGJ_TIMEOUT_MS: "1500", // 静默超时调短，交互 408 路径才能快速触发
    SYGJ_INTERACTION_TIMEOUT_MS: "8000",
    SYGJ_HEARTBEAT_MS: "0", // 离线套件不需要心跳探活
    SYGJ_WORKDIR: "D:\\env-workdir", // 环境变量默认目录，优先级高于页面全局配置
    SYGJ_PORT: "",
  },
});
const extraServers = []; // 额外实例（token / auto-answer），finally 统一关闭
let serverLog = "";
server.stdout.on("data", (d) => (serverLog += d));
server.stderr.on("data", (d) => (serverLog += d));

const base = `http://127.0.0.1:${PORT}`;
if (!(await waitPort(base + "/v1/models", 60, 100))) {
  console.log("服务未启动：\n" + serverLog);
  process.exit(1);
}

const chat = (body, headers = {}) =>
  fetch(base + "/v1/chat/completions", {
    method: "POST",
    headers: { "content-type": "application/json", ...headers },
    body: JSON.stringify(body),
  });

const postRespond = (body) =>
  fetch(base + "/sygj/respond", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(body),
  });

async function waitHealth200(url, tries = 60) {
  let last = null;
  for (let i = 0; i < tries; i++) {
    try {
      last = await fetch(url);
      if (last.status === 200) return last;
    } catch {}
    await sleep(100);
  }
  return last;
}

// 启一个额外实例测启动期配置（token / auto-answer / Origin 白名单）。
// 端口由调用方预先取好（freePort），共享同一个 mock CDP。
async function spawnInstance(port, extraEnv = {}) {
  const proc = spawn(process.execPath, [path.join(ROOT, "server.mjs"), "--port", String(port)], {
    cwd: ROOT,
    stdio: ["ignore", "pipe", "pipe"],
    env: {
      ...process.env,
      SYGJ_CDP_PORT: String(cdpPort),
      SYGJ_TIMEOUT_MS: "1500",
      SYGJ_INTERACTION_TIMEOUT_MS: "8000",
      SYGJ_HEARTBEAT_MS: "0",
      SYGJ_PORT: "",
      ...extraEnv,
    },
  });
  let log = "";
  proc.stdout.on("data", (d) => (log += d));
  proc.stderr.on("data", (d) => (log += d));
  const b = `http://127.0.0.1:${port}`;
  if (!(await waitPort(b + "/v1/models", 60, 100))) {
    console.log(`额外实例 ${port} 未启动：\n` + log);
    proc.kill();
    // 返回 null 会让调用方跳过整组断言（套件仍“全绿”）。这里显式计一次失败，避免假通过。
    check(`额外实例 ${port} 启动`, false, log.slice(-400));
    return null;
  }
  return { proc, base: b, getLog: () => log };
}

try {
  // 0a. CdpMini（SY-10）：连接超时关 socket、关闭连接立即拒绝 pending、send 定时器清理/unref
  {
    const { CdpMini } = await import("../lib/cdp-mini.mjs");
    class FakeWS {
      constructor(url) { this.url = url; this.listeners = {}; this.sent = []; this.closed = false; FakeWS.last = this; }
      addEventListener(type, fn) { (this.listeners[type] ||= []).push(fn); }
      emit(type, ev = {}) { for (const fn of [...(this.listeners[type] || [])]) fn(ev); }
      send(data) { this.sent.push(data); }
      close() { if (this.closed) return; this.closed = true; this.emit("close"); }
    }
    const origWS = globalThis.WebSocket;
    const origST = globalThis.setTimeout;
    const origCT = globalThis.clearTimeout;
    const timerRecs = [];
    globalThis.WebSocket = FakeWS;
    globalThis.setTimeout = (fn, ms, ...args) => {
      const t = origST(fn, ms, ...args);
      timerRecs.push({ t, ms, cleared: false });
      return t;
    };
    globalThis.clearTimeout = (t) => {
      const rec = timerRecs.find((r) => r.t === t);
      if (rec) rec.cleared = true;
      return origCT(t);
    };
    try {
      // 连接超时：reject 且主动 close socket
      const c1 = new CdpMini("ws://fake/timeout", { connectTimeoutMs: 15 });
      let err1 = null;
      try { await c1.connect(); } catch (e) { err1 = e; }
      check("CdpMini 连接超时 reject 并关闭 socket", /ws timeout/.test(err1?.message || "") && FakeWS.last.closed === true, `${err1?.message} closed=${FakeWS.last.closed}`);

      // 正常连接：connect 超时定时器在 open 后清理且已 unref
      const c2 = new CdpMini("ws://fake/open", { sendTimeoutMs: 5000, connectTimeoutMs: 2500 });
      const pOpen = c2.connect();
      const ws2 = FakeWS.last;
      ws2.emit("open");
      await pOpen;
      const connTimer = timerRecs.find((r) => r.ms === 2500);
      check("CdpMini open 后清理连接超时定时器（unref）", !!connTimer && connTimer.cleared === true && typeof connTimer.t.hasRef === "function" && connTimer.t.hasRef() === false, JSON.stringify(connTimer && { cleared: connTimer.cleared, ref: connTimer.t.hasRef?.() }));

      // send：响应到达立即 clearTimeout + 定时器 unref
      const s1 = c2.send("Runtime.evaluate", { expression: "1+1" });
      const sendTimer = timerRecs.find((r) => r.ms === 5000);
      check("CdpMini send 定时器 unref（未决时不阻止进程退出）", !!sendTimer && sendTimer.cleared === false && sendTimer.t.hasRef() === false, JSON.stringify(sendTimer && { cleared: sendTimer.cleared, ref: sendTimer.t.hasRef?.() }));
      const req = JSON.parse(ws2.sent.at(-1));
      ws2.emit("message", { data: JSON.stringify({ id: req.id, result: { value: 2 } }) });
      const ev1 = await s1;
      check("CdpMini send 响应后清理定时器并返回结果", ev1?.value === 2 && sendTimer.cleared === true, `value=${JSON.stringify(ev1)} cleared=${sendTimer.cleared}`);

      // 主动 close：pending 立即 reject，不等 sendTimeoutMs
      let closedCb = 0;
      const c3 = new CdpMini("ws://fake/close", { sendTimeoutMs: 5000, onClose: () => closedCb++ });
      const pOpen3 = c3.connect();
      const ws3Inst = FakeWS.last;
      ws3Inst.emit("open");
      await pOpen3;
      const s2 = c3.send("Page.captureScreenshot", {});
      const pendingTimer = timerRecs.filter((r) => r.ms === 5000).at(-1);
      const t0close = Date.now();
      c3.close();
      let err2 = null;
      try { await s2; } catch (e) { err2 = e; }
      check("CdpMini close 立即拒绝 pending 并清理其定时器", err2 && /ws closed/.test(err2.message) && Date.now() - t0close < 200 && pendingTimer.cleared === true && ws3Inst.closed === true && closedCb === 1, `${err2?.message} ${Date.now() - t0close}ms cleared=${pendingTimer.cleared} cb=${closedCb}`);

      // 对端断开（非主动 close）：pending 立即 reject 并回调 onClose
      let peerClosed = 0;
      const c4 = new CdpMini("ws://fake/peer", { sendTimeoutMs: 5000, onClose: () => peerClosed++ });
      const pOpen4 = c4.connect();
      const ws4 = FakeWS.last;
      ws4.emit("open");
      await pOpen4;
      const s3 = c4.send("Runtime.evaluate", {});
      const t0peer = Date.now();
      ws4.emit("close");
      let err3 = null;
      try { await s3; } catch (e) { err3 = e; }
      check("CdpMini 对端 close 立即拒绝 pending（不挂到 sendTimeout）", err3 && /ws closed/.test(err3.message) && Date.now() - t0peer < 200 && peerClosed === 1, `${err3?.message} ${Date.now() - t0peer}ms cb=${peerClosed}`);
    } finally {
      globalThis.WebSocket = origWS;
      globalThis.setTimeout = origST;
      globalThis.clearTimeout = origCT;
    }
  }

  // 0. 模型目录
  const r0 = await fetch(base + "/v1/models");
  const j0 = await r0.json();
  check("/v1/models 走真实目录", j0.sygj?.source === "catalog" && r0.status === 200, JSON.stringify(j0.sygj));
  const ids0 = j0.data.map((d) => d.id);
  check(
    "目录含 advanced/balanced/flagship 且不含内部模型",
    ids0.includes("advanced") && ids0.includes("balanced") && ids0.includes("flagship") && !ids0.includes("internal-general"),
    JSON.stringify(ids0)
  );
  check(
    "描述带展示名和分组",
    j0.data.find((d) => d.id === "advanced")?.description === "Qwen3.8-Max（通义千问）",
    j0.data.find((d) => d.id === "advanced")?.description
  );
  const flagship = j0.data.find((d) => d.id === "flagship");
  check(
    "富字段：计费倍率/徽章/上下文/真实型号别名",
    flagship?.credit_multiplier === 2.4 &&
      flagship?.badge_text === "订阅专享" &&
      flagship?.context_window === 256000 &&
      flagship?.max_tokens === 64000 &&
      JSON.stringify(flagship?.legacy_binding_ids) === JSON.stringify(["glm-5.3", "glm-5", "glm-5.1"]) &&
      JSON.stringify(flagship?.selection_alias_ids) === JSON.stringify(["extreme"]),
    JSON.stringify(flagship)
  );
  const r0b = await fetch(base + "/sygj/models");
  const j0b = await r0b.json().catch(() => ({}));
  check(
    "/sygj/models 默认关闭（404，不再泄露内部模型分组）",
    r0b.status === 404,
    `${r0b.status} ${JSON.stringify(j0b).slice(0, 160)}`
  );

  // 1. 非流式聚合 + 订阅前缓冲不丢 + thinking 元数据
  mock.reply = "Hello| |world";
  mock.think = "让我想想|再想想";
  const r1 = await chat({ model: "advanced", messages: [{ role: "user", content: "hi" }] });
  const j1 = await r1.json();
  check("非流式返回 200", r1.status === 200, JSON.stringify(j1).slice(0, 200));
  check("非流式内容完整（含订阅前缓冲）", j1.choices?.[0]?.message?.content === "Hello world", JSON.stringify(j1.choices?.[0]?.message?.content));
  check("usage 汇总正确", j1.usage?.prompt_tokens === 10 && j1.usage?.completion_tokens === 5, JSON.stringify(j1.usage));
  check("回带 x-sygj-session", !!r1.headers.get("x-sygj-session"), String(r1.headers.get("x-sygj-session")));
  check("sy gj 元信息含 run_id", j1.sygj?.run_id === "turn_mock", JSON.stringify(j1.sygj));
  check("非流式带 thinking 与计时", j1.sygj?.thinking === "让我想想再想想" && typeof j1.sygj?.timings?.first_thought_ms === "number", JSON.stringify(j1.sygj?.timings));
  mock.think = "";

  // 1b. ask.mjs 非流式：输出后立即退出（不再被 idleTimer 拖到 SYGJ_TIMEOUT）
  mock.reply = "ask-ok";
  const askRes = await new Promise((resolve) => {
    const t0 = Date.now();
    const p = spawn(process.execPath, [path.join(ROOT, "ask.mjs"), "hi"], {
      cwd: ROOT,
      env: { ...process.env, SYGJ_BASE: base, SYGJ_TIMEOUT: "4000", SYGJ_API_TOKEN: "" },
    });
    let out = "";
    let err = "";
    p.stdout.on("data", (d) => (out += d));
    p.stderr.on("data", (d) => (err += d));
    const killer = setTimeout(() => p.kill(), 8000);
    p.on("close", (code) => {
      clearTimeout(killer);
      resolve({ code, out, err, ms: Date.now() - t0 });
    });
  });
  check(
    "ask.mjs 非流式输出后立即退出（无 idleTimer 泄漏）",
    askRes.code === 0 && askRes.out.trim() === "ask-ok" && askRes.ms < 2000,
    `code=${askRes.code} ms=${askRes.ms} out=${JSON.stringify(askRes.out.slice(0, 80))} err=${askRes.err.slice(0, 120)}`
  );

  // 2. SSE 流式（含 reasoning_content + 状态注释行）
  mock.reply = "你|好|，世界";
  mock.think = "让我想想";
  const r2 = await chat({ model: "advanced", stream: true, messages: [{ role: "user", content: "hi" }] });
  const s2 = await sseCollect(r2);
  check("流式 200 + text/event-stream", r2.status === 200 && /text\/event-stream/.test(r2.headers.get("content-type") || ""));
  check("SSE 文本无丢失", s2.text === "你好，世界", JSON.stringify(s2.text));
  check("SSE 以 [DONE] 结束", s2.events.at(-1) === "[DONE]", String(s2.events.at(-1)));
  check("SSE 末尾带 usage", s2.events.some((e) => e !== "[DONE]" && JSON.parse(e).usage?.total_tokens === 15));
  check(
    "SSE 透传 thinking（reasoning_content）",
    s2.events.some((e) => e !== "[DONE]" && (() => { try { return JSON.parse(e).choices?.[0]?.delta?.reasoning_content === "让我想想"; } catch { return false; } })()),
    s2.events.filter((e) => e.includes("reasoning")).join(" | ").slice(0, 300)
  );
  check("SSE 状态注释行", s2.raw.includes(": sygj-status"), s2.raw.split("\n").filter((l) => l.startsWith(": ")).join(" | "));
  check("SSE 末尾带 sygj 元信息", s2.events.some((e) => e !== "[DONE]" && (() => { try { return JSON.parse(e).sygj?.run_id === "turn_mock"; } catch { return false; } })()));

  // 2b. 交互流程：上游提问 → 静默超时返回 408+交互 → /sygj/turn 轮询 → /sygj/respond → 拿到最终结果
  mock.reply = "部分";
  mock.ask = { requestId: "req-e2e-1", question: "选哪个方案？", options: ["方案A", "方案B"] };
  const t2b0 = Date.now();
  const r2b = await chat({ messages: [{ role: "user", content: "触发提问" }] });
  const j2b = await r2b.json().catch(() => ({}));
  check(
    "交互等待时静默超时返回 408 并带交互详情",
    r2b.status === 408 && j2b.sygj?.status === "waiting_interaction" && j2b.sygj?.interactions?.[0]?.question === "选哪个方案？" && j2b.sygj.interactions[0].request_id === "req-e2e-1",
    `${r2b.status} ${JSON.stringify(j2b).slice(0, 300)}`
  );
  check("408 在静默超时点返回（约 1.5s，而非交互宽限点）", Date.now() - t2b0 < 6000, `${Date.now() - t2b0}ms`);
  const sid2b = r2b.headers.get("x-sygj-session");
  const t2b = await (await fetch(base + "/sygj/turn?session_id=" + sid2b)).json();
  check(
    "/sygj/turn 显示轮次活跃且待应答",
    t2b.status === "waiting_interaction" && t2b.pending_interactions.length === 1 && t2b.text_head === "部分",
    JSON.stringify({ status: t2b.status, pending: t2b.pending_interactions, head: t2b.text_head })
  );
  const r2c = await fetch(base + "/sygj/respond", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ session_id: sid2b, request_id: "req-e2e-1", text: "方案A" }),
  });
  const j2c = await r2c.json();
  check("/sygj/respond 应答成功", r2c.status === 200 && j2c.ok === true && j2c.kind === "userQuestion", JSON.stringify(j2c).slice(0, 200));
  await sleep(400);
  const t2d = await (await fetch(base + "/sygj/turn?session_id=" + sid2b)).json();
  check(
    "应答后轮次完成，/sygj/turn 拿到最终结果",
    t2d.status === "done" && t2d.text === "部分" && t2d.interactions?.[0]?.answered === true && t2d.interactions?.[0]?.answer === "方案A",
    JSON.stringify({ status: t2d.status, text: t2d.text, it: t2d.interactions })
  );
  check(
    "mock 收到的应答 payload 是 {问题: 回答} 形状",
    mock.responds.at(-1)?.kind === "userQuestion" && mock.responds.at(-1).expr.includes("选哪个方案？") && mock.responds.at(-1).expr.includes("方案A"),
    mock.responds.at(-1)?.expr?.slice(0, 260)
  );
  mock.ask = null;
  mock.askSession = null;

  // 2c. 权限确认流程（复刻真实场景：permissionReview(UUID) 是信息性审核记录，
  //     request.permission(perm-N) 才是阻塞式请求 → 网关只把派生 id 交给人应答）
  mock.reply = "已读";
  mock.ask = { kind: "permission", requestId: "perm-review-e2e", derivedRequestId: "perm-e2e", question: null, options: null };
  mock.failFirstPermission = false;
  const r2e = await chat({ messages: [{ role: "user", content: "触发权限" }] });
  const j2e = await r2e.json().catch(() => ({}));
  const pending2e = (j2e.sygj?.interactions || []).filter((i) => i.actionable && !i.answered);
  check(
    "permission 交互只暴露可应答的派生 id，且带工具/路径详情",
    r2e.status === 408 &&
      pending2e.length === 1 &&
      pending2e[0].kind === "permission" &&
      pending2e[0].request_id === "perm-e2e" &&
      pending2e[0].tool === "read" &&
      String(pending2e[0].detail || "").includes("outside"),
    `${r2e.status} ${JSON.stringify(j2e.sygj?.interactions).slice(0, 280)}`
  );
  const sid2e = r2e.headers.get("x-sygj-session");
  const r2f = await fetch(base + "/sygj/respond", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ session_id: sid2e, granted: true }),
  });
  const j2f = await r2f.json();
  check("权限应答命中派生 id", r2f.status === 200 && j2f.ok === true && j2f.request_id === "perm-e2e", JSON.stringify(j2f).slice(0, 220));
  await sleep(400);
  const t2g = await (await fetch(base + "/sygj/turn?session_id=" + sid2e)).json();
  check("权限应答后轮次完成", t2g.status === "done" && t2g.text === "已读", JSON.stringify({ s: t2g.status, t: t2g.text }));
  const permCalls = mock.responds.filter((r) => r.kind === "permission");
  check(
    "上游只收到一次 respondPermission（派生 id）",
    permCalls.length === 1 && permCalls[0].expr.includes("perm-e2e") && !permCalls[0].expr.includes("perm-review-e2e"),
    JSON.stringify(permCalls.map((r) => r.expr.slice(0, 90)))
  );
  mock.ask = null;
  mock.askSession = null;
  mock.failFirstPermission = false;
  mock.permCalls = 0;

  // 3. history 透传（多轮上下文）
  mock.prompts.length = 0;
  mock.reply = "ok";
  await (
    await chat({
      messages: [
        { role: "system", content: "你是助手" },
        { role: "user", content: "第一问" },
        { role: "assistant", content: "第一答" },
        { role: "user", content: "第二问" },
      ],
    })
  ).json();
  const sent = mock.prompts[0];
  check(
    "上游收到 history（不含最后一条 user）",
    Array.isArray(sent?.history) && sent.history.length === 2 && sent.history[0].content === "第一问",
    JSON.stringify(sent?.history)
  );
  check("system 拼进当前 content", String(sent?.content || "").startsWith("[系统指令] 你是助手"), String(sent?.content).slice(0, 40));
  check("默认 workDir：SYGJ_WORKDIR 环境变量优先于页面全局配置", sent?.workDir === "D:\\env-workdir", JSON.stringify(sent?.workDir));

  // 4. 同 session 连续两轮（此前会误判 409）
  mock.reply = "a";
  const r4a = await chat({ messages: [{ role: "user", content: "第一轮" }] });
  const sid = r4a.headers.get("x-sygj-session");
  await r4a.json();
  const r4b = await chat({ messages: [{ role: "user", content: "第二轮" }] }, { "x-sygj-session": sid });
  check("同 session 连续两轮都成功（无 409）", r4b.status === 200, r4b.status + " " + (await r4b.text()).slice(0, 120));
  // 同 session 的旧轮次必须保留：按 turn_id 查第一轮仍应命中（回归 recordFinished 误删）
  const firstTurnId = r4a.headers.get("x-sygj-turn");
  const t4a = await (await fetch(base + "/sygj/turn?turn_id=" + firstTurnId)).json();
  check(
    "同 session 旧轮次仍可按 turn_id 查询",
    t4a.turn_id === firstTurnId && t4a.status === "done",
    JSON.stringify(t4a).slice(0, 200)
  );

  // 5. 并发同 session → 409
  mock.reply = "b";
  const [c1, c2] = await Promise.all([
    chat({ messages: [{ role: "user", content: "并发1" }] }, { "x-sygj-session": sid }),
    chat({ messages: [{ role: "user", content: "并发2" }] }, { "x-sygj-session": sid }),
  ]);
  const codes = [c1.status, c2.status].sort();
  check("并发同 session 返回 200/409", codes[0] === 200 && codes[1] === 409, JSON.stringify(codes));
  await c1.text().catch(() => {});
  await c2.text().catch(() => {});

  // 6. 原生端点
  mock.reply = "原生";
  const r6 = await fetch(base + "/sygj/prompt", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ content: "原生调用", history: [{ role: "user", content: "旧" }] }),
  });
  const j6 = await r6.json();
  check("原生端点 /sygj/prompt", r6.status === 200 && j6.content === "原生", JSON.stringify(j6).slice(0, 160));
  check("原生端点透传 history", mock.prompts.at(-1)?.history?.[0]?.content === "旧", JSON.stringify(mock.prompts.at(-1)?.history));

  // 6b. workDir 覆盖
  mock.reply = "覆盖";
  await (
    await chat({ messages: [{ role: "user", content: "指定目录" }], work_dir: "D:\\override\\dir" })
  ).json();
  check("请求体 work_dir 覆盖生效", mock.prompts.at(-1)?.workDir === "D:\\override\\dir", JSON.stringify(mock.prompts.at(-1)?.workDir));

  // 7. 客户端断开 → 取消上游（本轮仍在跑）
  mock.cancels.length = 0;
  mock.reply = "x".repeat(200);
  mock.endDelayMs = 5000;
  const ac = new AbortController();
  const rs = await fetch(base + "/v1/chat/completions", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ stream: true, messages: [{ role: "user", content: "断开测试" }] }),
    signal: ac.signal,
  });
  const reader = rs.body.getReader();
  await reader.read();
  ac.abort();
  await sleep(800);
  mock.endDelayMs = 0;
  check(
    "客户端断开后通知上游取消",
    mock.cancels.length > 0,
    "cancels=" + JSON.stringify(mock.cancels)
  );
  check(
    "取消参数带 sessionId + reason",
    mock.cancels[0]?.sessionId && mock.cancels[0]?.reason === "client_closed",
    JSON.stringify(mock.cancels[0])
  );

  // 8. 派发失败归档：prompt 被拒后 /sygj/turn 能查到 dispatch_failed + error
  mock.rejectPrompt = "rejected_by_mock";
  const r8 = await chat({ messages: [{ role: "user", content: "触发派发失败" }] });
  const j8 = await r8.json().catch(() => ({}));
  const sid8 = r8.headers.get("x-sygj-session");
  check("派发失败返回 502", r8.status === 502 && /未接受任务/.test(j8.error?.message || ""), `${r8.status} ${JSON.stringify(j8).slice(0, 160)}`);
  const t8 = await (await fetch(base + "/sygj/turn?session_id=" + sid8)).json();
  check("派发失败已归档到 /sygj/turn", t8.status === "dispatch_failed" && /未接受任务/.test(t8.error || ""), JSON.stringify(t8).slice(0, 200));
  mock.rejectPrompt = null;

  // 9. Origin 策略：默认拒绝带 Origin 的请求（含 OPTIONS 预检）
  const r9 = await fetch(base + "/v1/models", { headers: { origin: "http://evil.example" } });
  check("拒绝未白名单 Origin", r9.status === 403 && /不允许的 Origin/.test(await r9.text()), String(r9.status));
  const r9b = await fetch(base + "/v1/models", { method: "OPTIONS", headers: { origin: "http://evil.example" } });
  check("拒绝未白名单 Origin 预检", r9b.status === 403, String(r9b.status));
  const r9c = await fetch(base + "/v1/models");
  check("无 Origin 的本机请求放行", r9c.status === 200, String(r9c.status) + " " + (await r9c.text()).slice(0, 200));
  const instOrigin = await spawnInstance(await freePort(), { SYGJ_ALLOW_ORIGIN: "http://localhost:5173" });
  if (instOrigin) {
    extraServers.push(instOrigin.proc);
    const r9d = await fetch(instOrigin.base + "/v1/models", {
      method: "OPTIONS",
      headers: { origin: "http://localhost:5173", "sec-fetch-site": "cross-site", "access-control-request-method": "GET" },
    });
    await r9d.text().catch(() => {});
    check(
      "白名单 Origin + cross-site 预检放行（204 + ACAO）",
      r9d.status === 204 && r9d.headers.get("access-control-allow-origin") === "http://localhost:5173",
      `${r9d.status} acao=${r9d.headers.get("access-control-allow-origin")}`
    );
    const r9e = await fetch(instOrigin.base + "/v1/models", {
      headers: { origin: "http://localhost:5173", "sec-fetch-site": "cross-site" },
    });
    await r9e.text().catch(() => {});
    check(
      "白名单 Origin + cross-site 实际请求放行",
      r9e.status === 200 && r9e.headers.get("access-control-allow-origin") === "http://localhost:5173",
      `${r9e.status}`
    );
    const r9f = await fetch(instOrigin.base + "/v1/models", { headers: { "sec-fetch-site": "cross-site" } });
    await r9f.text().catch(() => {});
    check("无 Origin 的 cross-site 仍拒绝（403）", r9f.status === 403, String(r9f.status));
    const r9g = await fetch(instOrigin.base + "/v1/models", {
      headers: { origin: "http://evil.example", "sec-fetch-site": "cross-site" },
    });
    await r9g.text().catch(() => {});
    check("非白名单 Origin + cross-site 仍拒绝（403）", r9g.status === 403, String(r9g.status));
  } else {
    check("Origin 白名单实例启动", false, "spawnInstance 失败");
  }

  // 10. token 鉴权：额外实例带 --token，无/错 token 401，对 token 200
  const instToken = await spawnInstance(await freePort(), { SYGJ_API_TOKEN: "local-secret" });
  if (instToken) {
    extraServers.push(instToken.proc);
    const r10a = await fetch(instToken.base + "/v1/models");
    check("token 实例：无 token 返回 401", r10a.status === 401, String(r10a.status));
    const r10b = await fetch(instToken.base + "/v1/models", { headers: { authorization: "Bearer wrong" } });
    check("token 实例：错 token 返回 401", r10b.status === 401, String(r10b.status));
    const r10c = await fetch(instToken.base + "/v1/models", { headers: { "x-api-key": "local-secret" } });
    check("token 实例：x-api-key 正确返回 200", r10c.status === 200, String(r10c.status));
    const r10d = await waitHealth200(instToken.base + "/health"); // health 不需要 token；非阻塞缓存状态，轮询到就绪
    const j10d = r10d ? await r10d.json().catch(() => ({})) : {};
    check(
      "token 实例：/health 免鉴权且精简（无 pid/会话细节）",
      r10d?.status === 200 &&
        j10d.ok === true &&
        typeof j10d.service === "string" &&
        j10d.cdp?.connected === true &&
        Object.keys(j10d).sort().join(",") === "cdp,ok,service",
      `${r10d?.status} ${JSON.stringify(j10d).slice(0, 200)}`
    );
    const r10e = await fetch(instToken.base + "/sygj/status");
    await r10e.text().catch(() => {});
    check("token 实例：/sygj/status 未鉴权 401", r10e.status === 401, String(r10e.status));
    const r10f = await fetch(instToken.base + "/sygj/status", { headers: { authorization: "Bearer local-secret" } });
    const j10f = await r10f.json().catch(() => ({}));
    check(
      "token 实例：/sygj/status 鉴权后返回完整诊断",
      r10f.status === 200 &&
        j10f.ok === true &&
        typeof j10f.pid === "number" &&
        j10f.auto_approve === false &&
        Array.isArray(j10f.active_turns) &&
        j10f.cdp?.connected === true &&
        typeof j10f.timeout_ms === "number",
      `${r10f.status} ${JSON.stringify(j10f).slice(0, 220)}`
    );
  }

  // 10b. /health 非阻塞：CDP 挂起不响应时也应立即返回 503，不泄露内部字段
  const blackhole = http.createServer(() => {});
  await new Promise((r) => blackhole.listen(0, "127.0.0.1", r));
  try {
    const instSlow = await spawnInstance(await freePort(), {
      SYGJ_CDP_PORT: String(blackhole.address().port),
      SYGJ_API_TOKEN: "slow-secret",
    });
    if (instSlow) {
      extraServers.push(instSlow.proc);
      const tSlow = Date.now();
      const rs = await fetch(instSlow.base + "/health");
      const js = await rs.json().catch(() => ({}));
      const slowMs = Date.now() - tSlow;
      check(
        "CDP 无响应时 /health 非阻塞（<800ms）返回 503 且精简",
        rs.status === 503 &&
          slowMs < 800 &&
          js.ok === false &&
          js.cdp?.connected === false &&
          Object.keys(js).sort().join(",") === "cdp,ok,service",
        `${rs.status} ${slowMs}ms ${JSON.stringify(js).slice(0, 160)}`
      );
      const rs401 = await fetch(instSlow.base + "/sygj/status");
      await rs401.text().catch(() => {});
      check("慢 CDP 实例：/sygj/status 未鉴权 401", rs401.status === 401, String(rs401.status));
    } else {
      check("慢 CDP 实例启动", false, "spawnInstance 失败");
    }
  } finally {
    blackhole.closeAllConnections?.();
    blackhole.close();
  }

  // 11. AUTO_ANSWER：额外实例开启自动应答，上游提问后网关代答，轮次自动收尾
  mock.ask = { requestId: "req-auto-1", question: "自动答复测试？", options: [] };
  mock.responds.length = 0;
  const instAuto = await spawnInstance(await freePort(), { SYGJ_AUTO_ANSWER: "按你的最佳判断继续" });
  if (instAuto) {
    extraServers.push(instAuto.proc);
    mock.reply = "自动完成";
    const r11 = await fetch(instAuto.base + "/v1/chat/completions", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ messages: [{ role: "user", content: "触发自动应答" }] }),
    });
    const j11 = await r11.json().catch(() => ({}));
    check("AUTO_ANSWER 代答后轮次正常完成", r11.status === 200 && j11.choices?.[0]?.message?.content === "自动完成", `${r11.status} ${JSON.stringify(j11).slice(0, 180)}`);
    check("AUTO_ANSWER 已调用 respondUserQuestion", mock.responds.some((r) => r.kind === "userQuestion" && r.expr.includes("按你的最佳判断继续")), JSON.stringify(mock.responds.map((r) => r.kind)));
    // 参数必须是对象字面量，而不是被二次 JSON 编码的字符串。
    const autoExpr = mock.responds.find((r) => r.kind === "userQuestion")?.expr || "";
    check(
      "AUTO_ANSWER 传给上游的 answers 是对象而不是字符串",
      /respondUserQuestion\("[^"]*",\s*\{/.test(autoExpr),
      autoExpr.slice(0, 200)
    );
  }
  mock.ask = null;

  // 12. 手动应答：answers/selected 必须是对象/数组字面量（回归“双重 JSON 编码”）
  mock.reply = "选中";
  mock.ask = { requestId: "req-shape-1", question: "形状测试？", options: ["A", "B"] };
  mock.responds.length = 0;
  const r12 = await chat({ messages: [{ role: "user", content: "触发形状测试" }] });
  const sid12 = r12.headers.get("x-sygj-session");
  await r12.json().catch(() => ({}));
  await fetch(base + "/sygj/respond", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ session_id: sid12, request_id: "req-shape-1", text: "A" }),
  });
  const expr12 = mock.responds.at(-1)?.expr || "";
  check(
    "应答 answers 以对象字面量传入（非 JSON 字符串）",
    /respondUserQuestion\("[^"]*",\s*\{\s*"形状测试？"\s*:\s*"A"\s*\}/.test(expr12),
    expr12.slice(0, 220)
  );
  mock.ask = null;
  mock.askSession = null;

  // 13. 重复应答幂等：同一 request_id 第二次必须 409，且上游只被调用一次
  mock.reply = "幂等";
  mock.ask = { requestId: "req-idem-1", question: "幂等测试？", options: [] };
  mock.responds.length = 0;
  const r13 = await chat({ messages: [{ role: "user", content: "触发幂等" }] });
  const sid13 = r13.headers.get("x-sygj-session");
  await r13.json().catch(() => ({}));
  // 13a. turn_id 是可选的乐观锁：与活跃轮次不一致时必须拒绝，且不能打到上游
  const mismatch = await fetch(base + "/sygj/respond", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ session_id: sid13, turn_id: "bogus-turn", request_id: "req-idem-1", text: "X" }),
  });
  await mismatch.text().catch(() => {});
  check("turn_id 与活跃轮次不一致时 409", mismatch.status === 409, String(mismatch.status));
  check(
    "不一致的应答没有打到上游",
    mock.responds.filter((r) => r.expr.includes("req-idem-1")).length === 0,
    `calls=${mock.responds.length}`
  );
  const [i1, i2] = await Promise.all([
    fetch(base + "/sygj/respond", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ session_id: sid13, request_id: "req-idem-1", text: "A" }),
    }),
    fetch(base + "/sygj/respond", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ session_id: sid13, request_id: "req-idem-1", text: "B" }),
    }),
  ]);
  const idemCodes = [i1.status, i2.status].sort();
  await i1.text().catch(() => {});
  await i2.text().catch(() => {});
  const idemCalls = mock.responds.filter((r) => r.expr.includes("req-idem-1")).length;
  check("并发重复应答只有一次成功（200/409）", idemCodes[0] === 200 && idemCodes[1] === 409, JSON.stringify(idemCodes));
  check("并发重复应答上游只调用一次", idemCalls === 1, `calls=${idemCalls}`);
  const r13b = await fetch(base + "/sygj/respond", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ session_id: sid13, request_id: "req-idem-1", text: "C" }),
  });
  await r13b.text().catch(() => {});
  check("已应答交互再次应答返回 409", r13b.status === 409, String(r13b.status));
  mock.ask = null;
  mock.askSession = null;
  mock.responds.length = 0;

  // 14. 跨轮隔离：旧轮迟到分片/结束事件不得进入新轮
  mock.reply = "新轮";
  mock.injectStale = { text: "-STALE", loopEndReason: "stale_end", delayMs: 5 };
  const r14 = await chat({ messages: [{ role: "user", content: "跨轮隔离" }] });
  const j14 = await r14.json().catch(() => ({}));
  check(
    "旧轮迟到事件不污染新轮正文",
    r14.status === 200 && j14.choices?.[0]?.message?.content === "新轮",
    JSON.stringify(j14.choices?.[0]?.message?.content)
  );
  check(
    "旧轮迟到 sessionEnd 不篡改 loop_end_reason",
    j14.sygj?.loop_end_reason === "final_answer",
    JSON.stringify(j14.sygj?.loop_end_reason)
  );

  // 15. 上游自造 traceId 时仍能正常收尾（不能把每条事件都当“非本轮”丢掉）
  mock.traceId = "upstream-own-trace";
  mock.reply = "自造trace";
  const r15 = await chat({ messages: [{ role: "user", content: "自造 trace" }] });
  const j15 = await r15.json().catch(() => ({}));
  check(
    "上游自造 traceId 时轮次仍成功",
    r15.status === 200 && j15.choices?.[0]?.message?.content === "自造trace",
    `${r15.status} ${JSON.stringify(j15).slice(0, 200)}`
  );
  mock.traceId = null;

  // 16. 非法 session_id 不再静默清洗成空串，而是 400
  const r16 = await chat({ messages: [{ role: "user", content: "非法 session" }], session_id: "!!!" });
  await r16.text().catch(() => {});
  check("非法 session_id 返回 400", r16.status === 400, String(r16.status));

  // 17. 布尔参数必须是 JSON boolean，"false" 不能被当成批准（需要有活跃交互才会走到校验）
  mock.reply = "布尔";
  mock.ask = { requestId: "req-bool-1", question: "布尔测试？", options: ["A"] };
  mock.responds.length = 0;
  const r17a = await chat({ messages: [{ role: "user", content: "触发布尔校验" }] });
  const sid17 = r17a.headers.get("x-sygj-session");
  await r17a.json().catch(() => ({}));
  const r17 = await fetch(base + "/sygj/respond", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ session_id: sid17, request_id: "req-bool-1", granted: "false" }),
  });
  await r17.text().catch(() => {});
  check("字符串 granted 被拒绝（400）", r17.status === 400, String(r17.status));
  check("字符串 granted 没有打到上游", mock.responds.filter((r) => r.expr.includes("req-bool-1")).length === 0);
  mock.ask = null;
  mock.askSession = null;

  // 17b. /sygj/respond 按 kind 必填校验：缺参 400 且不打到上游（防止静默拒绝/空应答）
  const requiredCases = [
    {
      name: "userQuestion",
      ask: { requestId: "req-req-uq", question: "必填测试？", options: ["A"] },
      invalid: [
        ["缺少 text/answers", { request_id: "req-req-uq" }, /text|answers/],
        ["空白 text", { request_id: "req-req-uq", text: "   " }, /text|answers/],
        ["空 answers", { request_id: "req-req-uq", answers: {} }, /text|answers/],
      ],
      valid: { request_id: "req-req-uq", text: "A" },
      upstreamKind: "userQuestion",
    },
    {
      name: "permission",
      ask: { kind: "permission", requestId: "perm-req-val", derivedRequestId: "perm-val", question: null, options: null },
      invalid: [["缺少 granted", {}, /granted/]],
      valid: { request_id: "perm-val", granted: true },
      upstreamKind: "permission",
    },
    {
      name: "planApproval",
      ask: { kind: "planApproval", requestId: "plan-req-val", question: null, options: null },
      invalid: [["缺少 approved", { request_id: "plan-req-val" }, /approved/]],
      valid: { request_id: "plan-req-val", approved: true },
      upstreamKind: "planApproval",
    },
    {
      name: "batchJobApproval",
      ask: { kind: "batchJobApproval", requestId: "batch-req-val", question: null, options: null },
      invalid: [["缺少 approved", { request_id: "batch-req-val" }, /approved/]],
      valid: { request_id: "batch-req-val", approved: false },
      upstreamKind: "batchJobApproval",
    },
    {
      name: "productSelect",
      ask: { kind: "productSelect", requestId: "sel-req-val", question: null, options: null },
      invalid: [["缺少 selected/skip", { request_id: "sel-req-val" }, /selected|skip/]],
      valid: { request_id: "sel-req-val", selected: ["sku-1"] },
      upstreamKind: "productSelect",
    },
    {
      name: "fileSelect",
      ask: { kind: "fileSelect", requestId: "file-req-val", question: null, options: null },
      invalid: [["缺少 files/skip", { request_id: "file-req-val" }, /files|skip/]],
      valid: { request_id: "file-req-val", skip: true },
      upstreamKind: "fileSelect",
    },
  ];
  for (const tc of requiredCases) {
    mock.reply = "必填-" + tc.name;
    mock.ask = tc.ask;
    mock.askSession = null;
    mock.failFirstPermission = false;
    mock.permCalls = 0;
    mock.responds.length = 0;
    const rr = await chat({ messages: [{ role: "user", content: "触发必填-" + tc.name }] });
    const sidReq = rr.headers.get("x-sygj-session");
    await rr.json().catch(() => {});
    for (const [label, body, re] of tc.invalid) {
      const ri = await postRespond({ session_id: sidReq, ...body });
      const ji = await ri.json().catch(() => ({}));
      check(
        `${tc.name} ${label} 返回 400`,
        ri.status === 400 && re.test(ji.error?.message || ""),
        `${ri.status} ${JSON.stringify(ji).slice(0, 180)}`
      );
    }
    check(
      `${tc.name} 非法应答未打到上游`,
      mock.responds.filter((x) => x.kind === tc.upstreamKind).length === 0,
      JSON.stringify(mock.responds.map((x) => x.kind))
    );
    const rg = await postRespond({ session_id: sidReq, ...tc.valid });
    const jg = await rg.json().catch(() => ({}));
    check(`${tc.name} 合法应答成功（200）`, rg.status === 200 && jg.ok === true, `${rg.status} ${JSON.stringify(jg).slice(0, 180)}`);
    mock.ask = null;
    mock.askSession = null;
  }
  mock.responds.length = 0;

  // 18. 安全：Host 校验 + 跨站 Fetch Metadata + 调试端点默认关闭
  const hostStatus = await rawRequestStatus({ port: PORT, path: "/v1/models", headers: { host: "evil.example" } });
  check("非法 Host 被拒绝（403）", hostStatus === 403, String(hostStatus));
  const r18b = await fetch(base + "/v1/models", { headers: { "sec-fetch-site": "cross-site" } });
  await r18b.text().catch(() => {});
  check("跨站 Fetch Metadata 被拒绝（403）", r18b.status === 403, String(r18b.status));
  const r18c = await fetch(base + "/sygj/eval?expr=1");
  await r18c.text().catch(() => {});
  check("调试端点默认关闭（404）", r18c.status === 404, String(r18c.status));
  const r18d = await fetch(base + "/sygj/shot");
  await r18d.text().catch(() => {});
  check("截图端点默认关闭（404）", r18d.status === 404, String(r18d.status));

  // 19. 请求体过大 -> 413
  const big = "x".repeat(21 * 1024 * 1024);
  const r19 = await fetch(base + "/v1/chat/completions", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ messages: [{ role: "user", content: big }] }),
  }).catch(() => null);
  if (r19) {
    await r19.text().catch(() => {});
    check("超大请求体返回 413", r19.status === 413, String(r19.status));
  } else {
    check("超大请求体被拒绝（连接层）", true);
  }

  // 20. CDP 断开：在途轮次必须立刻终结，而不是等满静默超时
  mock.reply = "断开";
  mock.closeOnPrompt = true;
  const t20 = Date.now();
  const r20 = await chat({ messages: [{ role: "user", content: "CDP 断开" }] });
  const j20 = await r20.json().catch(() => ({}));
  check(
    "CDP 断开后在途轮次快速失败",
    r20.status === 502 && Date.now() - t20 < 5000,
    `${r20.status} ${Date.now() - t20}ms ${JSON.stringify(j20).slice(0, 160)}`
  );
  await sleep(300);

  // 21. 派发期客户端断开：不得留下活跃轮次/僵尸 session
  mock.reply = "x";
  mock.endDelayMs = 4000;
  const ac21 = new AbortController();
  const p21 = fetch(base + "/v1/chat/completions", {
    method: "POST",
    headers: { "content-type": "application/json", "x-sygj-session": "dispatch-abort-1" },
    body: JSON.stringify({ messages: [{ role: "user", content: "派发期断开" }] }),
    signal: ac21.signal,
  }).then((r) => r.text().catch(() => "")).catch(() => "");
  // 让请求进入派发阶段后立刻断开
  await sleep(60);
  ac21.abort();
  await p21;
  mock.endDelayMs = 0;
  await sleep(500);
  const t21 = await (await fetch(base + "/sygj/turn?session_id=dispatch-abort-1")).json().catch(() => ({}));
  check(
    "派发期断开后轮次已终结（不留 running 僵尸）",
    t21.status === "client_closed" || t21.status === "clientClosed" || t21.status === "not_found",
    JSON.stringify(t21).slice(0, 200)
  );

  // 22. 调试端点开启后的可用性（独立实例：SYGJ_DEBUG=1 + token）
  const instDebug = await spawnInstance(await freePort(), { SYGJ_DEBUG: "1", SYGJ_API_TOKEN: "dbg-secret" });
  if (instDebug) {
    extraServers.push(instDebug.proc);
    const hdr = { "content-type": "application/json", authorization: "Bearer dbg-secret" };
    const r22a = await fetch(instDebug.base + "/sygj/eval", { method: "POST", headers: hdr, body: JSON.stringify({ expr: "1+1" }) });
    const j22a = await r22a.json().catch(() => ({}));
    check("SYGJ_DEBUG=1 + token 时 /sygj/eval 可用（POST）", r22a.status === 200 && j22a.result === 2, `${r22a.status} ${JSON.stringify(j22a).slice(0, 160)}`);
    const r22b = await fetch(instDebug.base + "/sygj/eval?expr=1", { headers: { authorization: "Bearer dbg-secret" } });
    await r22b.text().catch(() => {});
    check("/sygj/eval 不再接受 GET", r22b.status === 404, String(r22b.status));
    const r22c = await fetch(instDebug.base + "/sygj/shot", { method: "POST", headers: hdr, body: JSON.stringify({ file: "../escape.png" }) });
    await r22c.text().catch(() => {});
    check("截图文件名不允许路径穿越", r22c.status === 400, String(r22c.status));
    const r22m = await fetch(instDebug.base + "/sygj/models", { headers: hdr });
    const j22m = await r22m.json().catch(() => ({}));
    check(
      "SYGJ_DEBUG=1 时 /sygj/models 返回完整分组（含 internal）",
      r22m.status === 200 && j22m.catalog?.groups.some((g) => g.internal && g.models.some((m) => m.id === "internal-general")),
      `${r22m.status} ${JSON.stringify(j22m.catalog?.groups?.map((g) => g.group))}`
    );
  } else {
    check("调试端点实例启动", false, "spawnInstance 失败");
  }

  // 23. 交互宽限用独立配置：408 之后应再等 INTERACTION_TIMEOUT_MS 才判失败
  //     主实例 TIMEOUT=1500 / INTERACTION=8000，所以 408 在 ~1.5s，interaction_timeout 在 ~9.5s。
  mock.reply = "宽限";
  mock.ask = { requestId: "req-grace-1", question: "宽限测试？", options: [] };
  const t23 = Date.now();
  const r23 = await chat({ messages: [{ role: "user", content: "触发宽限" }] });
  const sid23 = r23.headers.get("x-sygj-session");
  await r23.json().catch(() => ({}));
  const t408 = Date.now() - t23;
  await sleep(4000); // 若宽限错误地复用 TIMEOUT(1.5s)，此时轮次已经死了
  const mid = await (await fetch(base + "/sygj/turn?session_id=" + sid23)).json().catch(() => ({}));
  check("408 后 4s 轮次仍在等交互（宽限独立于静默超时）", mid.status === "waiting_interaction", JSON.stringify(mid).slice(0, 200));
  check("408 本身仍在静默超时时刻返回", t408 < 3500, `${t408}ms`);
  mock.ask = null;
  mock.askSession = null;
  // 收尾：主动应答掉，避免它拖到 8s 的 interaction_timeout 干扰后面用例
  await fetch(base + "/sygj/respond", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ session_id: sid23, request_id: "req-grace-1", text: "A" }),
  }).catch(() => {});

  // 24. 流式失败：必须是结构化 error 事件，不能把错误混进正文 + finish_reason:stop
  mock.reply = "半截";
  mock.ask = { requestId: "req-sse-err-1", question: "SSE 错误？", options: [] };
  const r24 = await chat({ stream: true, messages: [{ role: "user", content: "触发 SSE 失败" }] });
  const s24 = await sseCollect(r24);
  check("流式失败不再返回 [错误] 正文", !s24.text.includes("[错误]"), JSON.stringify(s24.text).slice(0, 160));
  mock.ask = null;

  // 25. 桥版本不符 / 桥彻底丢失：必须能重装与正确 503
  const instBridge = await spawnInstance(await freePort(), {});
  if (instBridge) {
    extraServers.push(instBridge.proc);
    mock.bridge = { installed: true, version: "1", hasBinding: true, hasApi: true };
    mock.reply = "重装后";
    const r25 = await fetch(instBridge.base + "/v1/chat/completions", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ messages: [{ role: "user", content: "桥版本旧" }] }),
    });
    const j25 = await r25.json().catch(() => ({}));
    check("桥版本不符时自动重装并正常回答", r25.status === 200 && j25.choices?.[0]?.message?.content === "重装后", `${r25.status} ${JSON.stringify(j25).slice(0, 160)}`);
    // 页面变成登录页/桥彻底不可用：先让实例感知连接失效（真实场景是刷新/导航），
    // 再发请求——否则暖连接会走 bridgeVerified 短路，测不到探测分支。
    mock.pageGone = true;
    for (const s of [...mock.sockets]) s({ method: "Runtime.executionContextsCleared", params: {} });
    await sleep(200);
    mock.bridge = { installed: false, version: null, hasBinding: false, hasApi: false };
    const r25b = await fetch(instBridge.base + "/v1/chat/completions", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ messages: [{ role: "user", content: "登录页" }] }),
    });
    const j25b = await r25b.json().catch(() => ({}));
    check("页面无 agent API 时返回 503", r25b.status === 503, `${r25b.status} ${JSON.stringify(j25b).slice(0, 160)}`);
    mock.pageGone = false;
    mock.bridge = { installed: true, version: null, hasBinding: true, hasApi: true };
  }

  // 26. 工具执行期静默不被误杀（真实实测：工具窗口内上游完全不发事件）
  //     独立实例：静默超时 1.5s，但 SYGJ_TOOL_TIMEOUT_MS 放大到 30s。
  //     工具静默 6s —— 远超 1.5s 常规超时，必须靠工具窗口才不被杀。
  const instTool = await spawnInstance(await freePort(), { SYGJ_TOOL_TIMEOUT_MS: "30000" });
  if (instTool) {
    extraServers.push(instTool.proc);
    mock.reply = "工具后回复";
    mock.toolSilentMs = 6000;
    const t26 = Date.now();
    const r26 = await fetch(instTool.base + "/v1/chat/completions", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ messages: [{ role: "user", content: "长工具测试" }] }),
    });
    const j26 = await r26.json().catch(() => ({}));
    const ms26 = Date.now() - t26;
    check(
      "工具执行期静默 6s（>常规超时 1.5s）不被误杀",
      r26.status === 200 && j26.choices?.[0]?.message?.content === "工具后回复",
      `${r26.status} ${ms26}ms ${JSON.stringify(j26).slice(0, 200)}`
    );
    check("工具轮次耗时确实超过常规静默超时", ms26 > 4000, `${ms26}ms`);
    mock.toolSilentMs = 0;
  } else {
    check("工具超时实例启动", false, "spawnInstance 失败");
  }

  // 27. 没有工具窗口保护时，同样的静默必须被杀（证明上一条测的是真机制）
  const instNoTool = await spawnInstance(await freePort(), {});
  if (instNoTool) {
    extraServers.push(instNoTool.proc);
    mock.reply = "不会到这";
    mock.toolSilentMs = 6000;
    // 对照组：静默期不发 toolCall，模拟“没有工具、就是纯粹静默”
    mock.silentWithToolCall = false;
    const r27 = await fetch(instNoTool.base + "/v1/chat/completions", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ messages: [{ role: "user", content: "纯静默" }] }),
    });
    const j27 = await r27.json().catch(() => ({}));
    check(
      "对照组：无工具窗口时同样静默会被超时收尾",
      r27.status === 504 || /超时/.test(j27?.error?.message || ""),
      `${r27.status} ${JSON.stringify(j27).slice(0, 160)}`
    );
    mock.toolSilentMs = 0;
    mock.silentWithToolCall = true;
  } else {
    check("对照组实例启动", false, "spawnInstance 失败");
  }

  // 28. SY-11：静默计时改 deadline/watchdog 后滚动刷新与超时语义保持不变
  const instWatch = await spawnInstance(await freePort(), { SYGJ_TIMEOUT_MS: "700" });
  if (instWatch) {
    extraServers.push(instWatch.proc);
    // 28a. 每 150ms 一片、共 8 片（约 1.2s > TIMEOUT 700ms）：事件持续刷新 deadline，不应被误杀
    mock.slowChunks = { parts: ["a", "b", "c", "d", "e", "f", "g", "h"], intervalMs: 150, end: true };
    const r28a = await fetch(instWatch.base + "/v1/chat/completions", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ messages: [{ role: "user", content: "慢速分片" }] }),
    });
    const j28a = await r28a.json().catch(() => ({}));
    check(
      "watchdog：持续有事件时跨过 TIMEOUT_MS 仍正常完成",
      r28a.status === 200 && j28a.choices?.[0]?.message?.content === "abcdefgh",
      `${r28a.status} ${JSON.stringify(j28a).slice(0, 200)}`
    );
    // 28b. 推 3 片后静默（end:false）：应在最后一片后约 TIMEOUT_MS（+刻度粒度）触发 504 api_timeout
    mock.slowChunks = { parts: ["x", "y", "z"], intervalMs: 100, end: false };
    const t28 = Date.now();
    const r28b = await fetch(instWatch.base + "/v1/chat/completions", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ messages: [{ role: "user", content: "分片后静默" }] }),
    });
    const j28b = await r28b.json().catch(() => ({}));
    const ms28 = Date.now() - t28;
    // 最后一片约在 300ms，静默 700ms → 约 1000ms 后超时；上限留 800ms 给 tick 粒度与调度
    check(
      "watchdog：事件停止后在静默窗口到点超时（504）",
      r28b.status === 504 && /等待生意管家回复超时/.test(j28b.error?.message || "") && j28b.error?.code === "504" && ms28 >= 850 && ms28 < 2600,
      `${r28b.status} ${ms28}ms ${JSON.stringify(j28b).slice(0, 200)}`
    );
    mock.slowChunks = null;
  } else {
    check("watchdog 实例启动", false, "spawnInstance 失败");
  }

  // 29. SY-4：SSE 保活注释帧（工具期长时间静默时维持连接与客户端空闲计时）
  const instKeep = await spawnInstance(await freePort(), {
    SYGJ_SSE_KEEPALIVE_MS: "150",
    SYGJ_TIMEOUT_MS: "1500",
    SYGJ_TOOL_TIMEOUT_MS: "10000",
  });
  if (instKeep) {
    extraServers.push(instKeep.proc);
    // 29a. 工具静默 1s 期间应收到 : sygj-keepalive 注释帧，流正常收尾且不污染正文
    mock.reply = "存活";
    mock.toolSilentMs = 1000;
    const r29 = await fetch(instKeep.base + "/v1/chat/completions", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ stream: true, messages: [{ role: "user", content: "keepalive" }] }),
    });
    const s29 = await sseCollect(r29);
    check(
      "SSE 静默期发送 : sygj-keepalive 注释帧（含 status/idle_ms）",
      s29.comments.filter((c) => c.startsWith("sygj-keepalive")).length >= 3 &&
        s29.comments.some((c) => {
          try {
            const j = JSON.parse(c.slice("sygj-keepalive".length));
            return typeof j.status === "string" && typeof j.idle_ms === "number";
          } catch {
            return false;
          }
        }),
      JSON.stringify(s29.comments).slice(0, 240)
    );
    check(
      "keepalive 不污染正文/事件且以 [DONE] 正常收尾",
      s29.text === "存活" && s29.done === true && s29.events.at(-1) === "[DONE]",
      `text=${JSON.stringify(s29.text)} done=${s29.done}`
    );
    // 29b. ask.mjs --stream：空闲计时 700ms < 工具静默 1600ms，靠 keepalive 不中断并拿到结果
    mock.reply = "工具完成";
    mock.toolSilentMs = 1600;
    const askStreamRes = await new Promise((resolve) => {
      const t0 = Date.now();
      const p = spawn(process.execPath, [path.join(ROOT, "ask.mjs"), "--stream", "hi"], {
        cwd: ROOT,
        env: { ...process.env, SYGJ_BASE: instKeep.base, SYGJ_TIMEOUT: "700", SYGJ_API_TOKEN: "" },
      });
      let out = "";
      let err = "";
      p.stdout.on("data", (d) => (out += d));
      p.stderr.on("data", (d) => (err += d));
      const killer = setTimeout(() => p.kill(), 10000);
      p.on("close", (code) => {
        clearTimeout(killer);
        resolve({ code, out, err, ms: Date.now() - t0 });
      });
    });
    check(
      "ask.mjs --stream 在工具静默超过空闲超时时靠 keepalive 正常完成",
      askStreamRes.code === 0 && askStreamRes.out.includes("工具完成") && !askStreamRes.err.includes("流式读取中断") && askStreamRes.ms > 1000,
      `code=${askStreamRes.code} ms=${askStreamRes.ms} out=${JSON.stringify(askStreamRes.out.slice(0, 80))} err=${askStreamRes.err.slice(-160)}`
    );
    mock.toolSilentMs = 0;
  } else {
    check("keepalive 实例启动", false, "spawnInstance 失败");
  }

  // 30. SY-5：autoRespond 失败后立即释放非流式 HTTP 等待者（408 + 交互详情），不卡到交互超时拿 504
  const instAutoFail = await spawnInstance(await freePort(), { SYGJ_AUTO_ANSWER: "自动回答" });
  if (instAutoFail) {
    extraServers.push(instAutoFail.proc);
    mock.reply = "人工接管完成";
    mock.ask = { requestId: "req-autofail-1", question: "自动失败测试？", options: [] };
    mock.askSession = null;
    mock.responds.length = 0;
    mock.userQuestionFailures = 1;
    const t30 = Date.now();
    const r30 = await fetch(instAutoFail.base + "/v1/chat/completions", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ messages: [{ role: "user", content: "触发自动应答失败" }] }),
    });
    const j30 = await r30.json().catch(() => ({}));
    const ms30 = Date.now() - t30;
    const sid30 = r30.headers.get("x-sygj-session");
    check(
      "autoRespond 失败后非流式立即返回 408（非 900s 后 504）且带交互详情",
      r30.status === 408 &&
        /等待交互应答/.test(j30.error?.message || "") &&
        j30.sygj?.status === "waiting_interaction" &&
        (j30.sygj?.interactions || []).some((i) => i.request_id === "req-autofail-1" && !i.answered) &&
        ms30 < 3000,
      `${r30.status} ${ms30}ms ${JSON.stringify(j30).slice(0, 260)}`
    );
    check(
      "autoRespond 失败已尝试过上游一次并回滚为待人工应答",
      mock.responds.filter((x) => x.kind === "userQuestion").length === 1,
      JSON.stringify(mock.responds.map((x) => x.kind))
    );
    const t30mid = await (await fetch(instAutoFail.base + "/sygj/turn?session_id=" + sid30)).json().catch(() => ({}));
    check("autoRespond 失败后轮次仍活跃等待人工应答", t30mid.status === "waiting_interaction", JSON.stringify(t30mid).slice(0, 200));
    const r30resp = await fetch(instAutoFail.base + "/sygj/respond", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ session_id: sid30, request_id: "req-autofail-1", text: "人工回答" }),
    });
    const j30resp = await r30resp.json().catch(() => ({}));
    check("人工接管应答成功（200）", r30resp.status === 200 && j30resp.ok === true, `${r30resp.status} ${JSON.stringify(j30resp).slice(0, 180)}`);
    await sleep(400);
    const t30end = await (await fetch(instAutoFail.base + "/sygj/turn?session_id=" + sid30)).json().catch(() => ({}));
    check(
      "人工接管后轮次完成并拿到结果",
      t30end.status === "done" && t30end.text === "人工接管完成",
      JSON.stringify({ status: t30end.status, text: t30end.text }).slice(0, 200)
    );
    mock.ask = null;
    mock.askSession = null;
    mock.userQuestionFailures = 0;
    mock.responds.length = 0;
  } else {
    check("自动应答失败实例启动", false, "spawnInstance 失败");
  }

  // 31. SY-12：多条 system 合并 / history 字符预算 / 复用 session 不重发历史
  // 31a. 多条 system 全部保留（按原顺序、空行连接），system 不混进 history
  mock.reply = "多系统";
  mock.prompts.length = 0;
  const r31a = await chat({
    messages: [
      { role: "system", content: "指令A" },
      { role: "system", content: [{ type: "text", text: "指令B" }] },
      { role: "user", content: "第一问" },
      { role: "assistant", content: "第一答" },
      { role: "system", content: "指令C" },
      { role: "user", content: "第二问" },
    ],
  });
  const j31a = await r31a.json().catch(() => ({}));
  const p31a = mock.prompts.at(-1);
  check(
    "多条 system 消息按顺序全部合并进当前 content",
    r31a.status === 200 && p31a?.content === "[系统指令] 指令A\n\n指令B\n\n指令C\n\n第二问",
    `${r31a.status} ${JSON.stringify(p31a?.content).slice(0, 200)}`
  );
  check(
    "system 不混进 history，history 仍只含 user/assistant",
    Array.isArray(p31a?.history) && p31a.history.length === 2 && p31a.history[0].content === "第一问" && p31a.history[1].content === "第一答",
    JSON.stringify(p31a?.history)
  );

  // 31b. 显式复用 session（header 或 body session_id）：默认不再重发 messages 历史
  mock.prompts.length = 0;
  const r31b = await chat(
    {
      messages: [
        { role: "user", content: "旧问题" },
        { role: "assistant", content: "旧回答" },
        { role: "user", content: "新问题" },
      ],
    },
    { "x-sygj-session": "reuse-no-history-1" }
  );
  const j31b = await r31b.json().catch(() => ({}));
  const p31b = mock.prompts.at(-1);
  check(
    "x-sygj-session 复用：默认不重发历史，只发当前 user",
    r31b.status === 200 && p31b?.content === "新问题" && (p31b?.history?.length || 0) === 0,
    `${r31b.status} content=${JSON.stringify(p31b?.content)} history=${JSON.stringify(p31b?.history)}`
  );
  const r31c = await chat({
    session_id: "reuse-no-history-2",
    messages: [
      { role: "user", content: "旧问题2" },
      { role: "assistant", content: "旧回答2" },
      { role: "user", content: "新问题2" },
    ],
  });
  const j31c = await r31c.json().catch(() => ({}));
  const p31c = mock.prompts.at(-1);
  check(
    "body session_id 复用：默认不重发历史",
    r31c.status === 200 && p31c?.content === "新问题2" && (p31c?.history?.length || 0) === 0,
    `${r31c.status} content=${JSON.stringify(p31c?.content)} history=${JSON.stringify(p31c?.history)}`
  );

  // 31d. history 字符预算（总 1000 / 单条 300）与 SYGJ_REUSE_SESSION_HISTORY=1 开关
  const instHist = await spawnInstance(await freePort(), {
    SYGJ_HISTORY_MAX_CHARS: "1000",
    SYGJ_HISTORY_ITEM_MAX_CHARS: "300",
    SYGJ_REUSE_SESSION_HISTORY: "1",
  });
  if (instHist) {
    extraServers.push(instHist.proc);
    const pad = (tag, len) => tag + "x".repeat(len - tag.length);
    mock.reply = "预算";
    mock.prompts.length = 0;
    const r31d = await fetch(instHist.base + "/v1/chat/completions", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        messages: [
          { role: "user", content: pad("m1:", 300) },
          { role: "assistant", content: pad("m2:", 300) },
          { role: "user", content: "m3:" + "y".repeat(800) },
          { role: "assistant", content: pad("m4:", 300) },
          { role: "user", content: "最后" },
        ],
      }),
    });
    const j31d = await r31d.json().catch(() => ({}));
    const h31 = mock.prompts.at(-1)?.history || [];
    const total31 = h31.reduce((n, x) => n + x.content.length, 0);
    check(
      "history 单条超上限截断并加标记（300 + …[截断]）",
      h31.length === 3 &&
        h31[0].content.startsWith("m2:") &&
        h31[1].content.startsWith("m3:") &&
        h31[1].content.length === 305 &&
        h31[1].content.endsWith("…[截断]") &&
        h31[2].content.startsWith("m4:"),
      JSON.stringify(h31.map((x) => ({ role: x.role, len: x.content.length, head: x.content.slice(0, 4), tail: x.content.slice(-5) })))
    );
    check(
      "history 总字符预算内从最近往前保留、更早条目整条丢弃",
      r31d.status === 200 && h31.length === 3 && total31 <= 1000 && h31[0].content.length === 300 && h31[2].content.length === 300,
      `${r31d.status} total=${total31} len=${h31.length} ${JSON.stringify(j31d).slice(0, 120)}`
    );

    // 原生端点 /sygj/prompt 的 history 同样受预算约束
    mock.prompts.length = 0;
    const r31e = await fetch(instHist.base + "/sygj/prompt", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        content: "原生预算",
        history: [
          { role: "user", content: pad("h1:", 300) },
          { role: "assistant", content: pad("h2:", 300) },
          { role: "user", content: pad("h3:", 300) },
          { role: "assistant", content: "z".repeat(900) },
        ],
      }),
    });
    const j31e = await r31e.json().catch(() => ({}));
    const nh31 = mock.prompts.at(-1)?.history || [];
    const nTotal31 = nh31.reduce((n, x) => n + x.content.length, 0);
    check(
      "原生端点 history 同样受单条/总字符预算约束",
      r31e.status === 200 &&
        nh31.length === 3 &&
        nh31[0].content.startsWith("h2:") &&
        nh31[1].content.startsWith("h3:") &&
        nh31[2].content.length === 305 &&
        nh31[2].content.endsWith("…[截断]") &&
        nTotal31 <= 1000,
      `${r31e.status} len=${nh31.length} total=${nTotal31} ${JSON.stringify(j31e).slice(0, 120)}`
    );

    // SYGJ_REUSE_SESSION_HISTORY=1：显式复用 session 时恢复重发历史
    mock.prompts.length = 0;
    const r31f = await fetch(instHist.base + "/v1/chat/completions", {
      method: "POST",
      headers: { "content-type": "application/json", "x-sygj-session": "reuse-with-history-1" },
      body: JSON.stringify({
        messages: [
          { role: "user", content: "旧" },
          { role: "assistant", content: "旧答" },
          { role: "user", content: "新" },
        ],
      }),
    });
    const j31f = await r31f.json().catch(() => ({}));
    const p31f = mock.prompts.at(-1);
    check(
      "SYGJ_REUSE_SESSION_HISTORY=1 时复用 session 仍重发历史",
      r31f.status === 200 && p31f?.content === "新" && p31f?.history?.length === 2 && p31f.history[0].content === "旧",
      `${r31f.status} ${JSON.stringify(p31f?.history)} ${JSON.stringify(j31f).slice(0, 120)}`
    );
  } else {
    check("history 预算实例启动", false, "spawnInstance 失败");
  }

  // 32. SY-13：取消语义保守化（离线假 CDP/页面桩；仍待真机 AgentHub 实测迟到事件时序）
  const abortStreamingTurn = async (baseUrl, sid) => {
    const ac = new AbortController();
    const rs = await fetch(baseUrl + "/v1/chat/completions", {
      method: "POST",
      headers: { "content-type": "application/json", "x-sygj-session": sid },
      body: JSON.stringify({ stream: true, messages: [{ role: "user", content: "取消隔离测试" }] }),
      signal: ac.signal,
    });
    const reader = rs.body.getReader();
    await reader.read();
    ac.abort();
    await sleep(250);
  };
  const retrySession = (baseUrl, sid, content = "重试") =>
    fetch(baseUrl + "/v1/chat/completions", {
      method: "POST",
      headers: { "content-type": "application/json", "x-sygj-session": sid },
      body: JSON.stringify({ messages: [{ role: "user", content }] }),
    });

  // 32a. 默认配置（未设 SYGJ_CANCEL_DRAIN_MS）：取消 ack 后不立刻放开同 session
  {
    const instCancelDefault = await spawnInstance(await freePort(), { SYGJ_TIMEOUT_MS: "1500" });
    if (instCancelDefault) {
      extraServers.push(instCancelDefault.proc);
      const sidDef = "cancel-default-drain-1";
      mock.suppressEndSessions.add(sidDef);
      mock.reply = "旧轮";
      mock.endDelayMs = 5000;
      mock.cancels.length = 0;
      await abortStreamingTurn(instCancelDefault.base, sidDef);
      mock.endDelayMs = 0;
      const rDef = await retrySession(instCancelDefault.base, sidDef);
      const jDef = await rDef.json().catch(() => ({}));
      check(
        "SY-13 默认取消 ack 后仍处于保守 draining（同 session 立即重试 409 取消中）",
        rDef.status === 409 && /取消中/.test(jDef.error?.message || "") && mock.cancels.some((c) => c.sessionId === sidDef),
        `${rDef.status} ${JSON.stringify(jDef).slice(0, 200)} cancels=${JSON.stringify(mock.cancels.map((c) => c.sessionId))}`
      );
      const stDef = await (await fetch(instCancelDefault.base + "/sygj/status")).json().catch(() => ({}));
      check(
        "SY-13 /sygj/status 的 draining_sessions 能观察到取消中的 session",
        Array.isArray(stDef.draining_sessions) && stDef.draining_sessions.includes(sidDef),
        JSON.stringify(stDef.draining_sessions)
      );
    } else {
      check("SY-13 默认取消实例启动", false, "spawnInstance 失败");
    }
  }

  // 32b. 保守窗口到期后放开；新轮启动后旧 traceId 迟到事件仍被隔离
  {
    const instCancel = await spawnInstance(await freePort(), {
      SYGJ_CANCEL_DRAIN_MS: "900",
      SYGJ_CANCEL_GRACE_MS: "4000",
      SYGJ_TIMEOUT_MS: "1500",
    });
    if (instCancel) {
      extraServers.push(instCancel.proc);
      const sid = "cancel-window-trace-1";
      mock.suppressEndSessions.add(sid);
      mock.reply = "旧轮内容";
      mock.endDelayMs = 5000;
      mock.cancels.length = 0;
      mock.prompts.length = 0;
      await abortStreamingTurn(instCancel.base, sid);
      const oldTrace = mock.prompts.at(-1)?.traceId;
      check("SY-13 旧轮 prompt 带网关 traceId（用于跨轮隔离）", !!oldTrace, JSON.stringify(mock.prompts.at(-1))?.slice(0, 160));
      const rMid = await retrySession(instCancel.base, sid);
      const jMid = await rMid.json().catch(() => ({}));
      check(
        "SY-13 保守窗口内同 session 重试返回 409",
        rMid.status === 409 && /取消中/.test(jMid.error?.message || ""),
        `${rMid.status} ${JSON.stringify(jMid).slice(0, 160)}`
      );

      await sleep(950); // 超过 DRAIN 900ms（取消 ack 在 helper 的 250ms sleep 内已完成）
      mock.suppressEndSessions.delete(sid);
      mock.endDelayMs = 600;
      mock.reply = "新轮干净";
      mock.prompts.length = 0;
      const rNew = await fetch(instCancel.base + "/v1/chat/completions", {
        method: "POST",
        headers: { "content-type": "application/json", "x-sygj-session": sid },
        body: JSON.stringify({ stream: true, messages: [{ role: "user", content: "窗口后新轮" }] }),
      });
      const newTrace = mock.prompts.at(-1)?.traceId;
      const newTurnId = rNew.headers.get("x-sygj-turn");
      // 新轮活跃期间注入旧轮带 traceId 的迟到分片与结束事件
      pushNotify("update.messageChunk", { sessionId: sid, traceId: oldTrace, content: "-STALE" });
      pushNotify("update.sessionEnd", { sessionId: sid, traceId: oldTrace, loopEndReason: "stale_end" });
      const sNew = await sseCollect(rNew);
      mock.endDelayMs = 0;
      check(
        "SY-13 保守窗口到期后可复用同 session，且旧 traceId 迟到事件不污染新轮",
        rNew.status === 200 && sNew.text === "新轮干净" && sNew.done === true && newTrace && newTrace !== oldTrace,
        `status=${rNew.status} text=${JSON.stringify(sNew.text)} trace=${newTrace} vs ${oldTrace}`
      );
      const tNew = await (await fetch(instCancel.base + "/sygj/turn?turn_id=" + encodeURIComponent(newTurnId || ""))).json().catch(() => ({}));
      check(
        "SY-13 旧 traceId 迟到 sessionEnd 不篡改新轮归档结果（仍为 final_answer/done）",
        tNew.status === "done" && tNew.loop_end_reason === "final_answer",
        JSON.stringify({ status: tNew.status, reason: tNew.loop_end_reason }).slice(0, 160)
      );
    } else {
      check("SY-13 保守窗口实例启动", false, "spawnInstance 失败");
    }
  }

  // 32c. 旧轮终态（无 traceId 的 sessionEnd）先到：cancel ack 后提前放开，不等保守窗口
  {
    const instTerm = await spawnInstance(await freePort(), {
      SYGJ_CANCEL_DRAIN_MS: "5000",
      SYGJ_CANCEL_GRACE_MS: "8000",
      SYGJ_TIMEOUT_MS: "1500",
    });
    if (instTerm) {
      extraServers.push(instTerm.proc);
      const sid = "cancel-terminal-release-1";
      mock.suppressEndSessions.add(sid);
      mock.reply = "旧轮";
      mock.endDelayMs = 5000;
      mock.cancels.length = 0;
      await abortStreamingTurn(instTerm.base, sid);
      mock.endDelayMs = 0;
      const rBefore = await retrySession(instTerm.base, sid);
      await rBefore.text().catch(() => {});
      check("SY-13 终态到达前同 session 重试仍 409", rBefore.status === 409, String(rBefore.status));
      pushNotify("update.sessionEnd", { sessionId: sid, loopEndReason: "cancelled" });
      await sleep(150);
      mock.suppressEndSessions.delete(sid);
      mock.reply = "终态后";
      const rAfter = await retrySession(instTerm.base, sid);
      const jAfter = await rAfter.json().catch(() => ({}));
      check(
        "SY-13 旧轮无 traceId 的 sessionEnd 终态到达后提前放开（不等 5s 保守窗口）",
        rAfter.status === 200 && jAfter.choices?.[0]?.message?.content === "终态后",
        `${rAfter.status} ${JSON.stringify(jAfter).slice(0, 180)}`
      );
    } else {
      check("SY-13 终态提前放开实例启动", false, "spawnInstance 失败");
    }
  }

  // 32d. 取消未被上游确认（返回 err:...）：不按 DRAIN 窗口提前放开，保守等到 GRACE 硬上限
  {
    const instErr = await spawnInstance(await freePort(), {
      SYGJ_CANCEL_DRAIN_MS: "200",
      SYGJ_CANCEL_GRACE_MS: "2000",
      SYGJ_TIMEOUT_MS: "1500",
    });
    if (instErr) {
      extraServers.push(instErr.proc);
      const sid = "cancel-err-ack-1";
      mock.suppressEndSessions.add(sid);
      mock.reply = "旧轮";
      mock.endDelayMs = 5000;
      mock.cancelResult = "err:mock_cancel_rejected";
      mock.cancels.length = 0;
      await abortStreamingTurn(instErr.base, sid);
      const r1 = await retrySession(instErr.base, sid);
      await r1.text().catch(() => {});
      check("SY-13 取消未被确认时同 session 重试 409", r1.status === 409, `${r1.status}`);
      await sleep(350);
      const r2 = await retrySession(instErr.base, sid);
      await r2.text().catch(() => {});
      check("SY-13 取消 err 响应不会触发 DRAIN 窗口提前放开（仍 409）", r2.status === 409, `${r2.status}`);
      await sleep(1800); // 距取消约 2.4s > GRACE 2s
      mock.cancelResult = null;
      mock.endDelayMs = 0;
      mock.suppressEndSessions.delete(sid);
      mock.reply = "grace 后";
      const r3 = await retrySession(instErr.base, sid);
      const j3 = await r3.json().catch(() => ({}));
      check(
        "SY-13 取消未确认时在 CANCEL_GRACE_MS 硬上限后放开",
        r3.status === 200 && j3.choices?.[0]?.message?.content === "grace 后",
        `${r3.status} ${JSON.stringify(j3).slice(0, 160)}`
      );
      mock.cancelResult = null;
    } else {
      check("SY-13 取消未确认实例启动", false, "spawnInstance 失败");
    }
  }
} catch (e) {
  state.fail++;
  console.log("FAIL  测试脚本异常: " + (e?.stack || e));
} finally {
  for (const p of extraServers) p.kill();
  server.kill();
  cdpServer.close();
  await sleep(300);
}

console.log(`\n${state.pass} passed, ${state.fail} failed`);
if (state.fail) {
  console.log("\n---- server log (tail) ----\n" + serverLog.split("\n").slice(-25).join("\n"));
}
process.exit(state.fail ? 1 : 0);
