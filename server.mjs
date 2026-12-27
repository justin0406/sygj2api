#!/usr/bin/env node
/**
 * sygj2api —— 把「生意管家」(AgentHub 1.0.10) 的对话能力提取成 HTTP API。
 *
 * 原理（参考 xx2api 类项目的「复用原程序登录态 / 借壳」思路）：
 *   1. 生意管家是 Electron 应用，renderer 里 window.electronAPI.agent.send(method, params)
 *      可以调起 Go agent-core 的 JSON-RPC（session.prompt / session.* / cron.* / config.update ...）。
 *   2. 以 --remote-debugging-port=9222 启动生意管家后，本服务通过 CDP 连上 sygj:// 页面，
 *      在页面主世界执行 window.electronAPI.agent.send(...)，并订阅 agent.onNotification(...)
 *      拿到流式输出；再翻译成 OpenAI 兼容的 /v1/chat/completions（JSON + SSE）。
 *
 * 零依赖：只用 Node 22 内置 http / fetch / WebSocket。
 *
 * 用法：
 *   node server.mjs [--port 8787] [--token xxx] [--auto-approve] [--debug]
 *   SYGJ_PORT / SYGJ_CDP_PORT / SYGJ_API_TOKEN / SYGJ_TIMEOUT_MS / SYGJ_AUTO_APPROVE
 *
 * 前置：生意管家需带 CDP 参数启动（见 start-agent-hub.cmd）。
 */
import http from "node:http";
import fs from "node:fs/promises";
import path from "node:path";
import { randomUUID, timingSafeEqual } from "node:crypto";
// 失败终态常量与 ask.mjs 共享（ask 的 result/--wait 依赖同一集合停止轮询）。新增失败终态只改 lib/constants.mjs。
import { FAILED_STATUS } from "./lib/constants.mjs";

// ------------------------------- 配置 -------------------------------
const argv = process.argv.slice(2);
// 支持 --name value / --name=value 两种写法；flag 位于末尾或缺值一律视为配置错误。
const arg = (name, fallback) => {
  const eq = argv.find((a) => a.startsWith(`${name}=`));
  if (eq) return eq.slice(name.length + 1);
  const i = argv.indexOf(name);
  if (i === -1) return fallback;
  const v = argv[i + 1];
  if (v === undefined || v.startsWith("--")) {
    console.error(`[配置错误] ${name} 缺少取值`);
    process.exit(2);
  }
  return v;
};
// 路径/文本类参数与数字参数同样 fail-fast，避免 --token 缺值被静默当成“关闭鉴权”。
const argStr = (name, envValue) => {
  const v = arg(name, envValue ?? "");
  return String(v ?? "").trim();
};
// 数字配置统一校验：非法值（abc / 负数 / 越界 / --port 缺参）必须 fail-fast，
// 否则 Number("abc")=NaN 会让 setTimeout(NaN) 退化成 0，表现为「每轮瞬间超时」却无任何报错。
const numConfig = (name, raw, fallback, min = 1, max = Number.MAX_SAFE_INTEGER) => {
  const s = String(raw ?? "").trim();
  if (!s) return fallback;
  const v = Number(s);
  if (!Number.isFinite(v) || v < min || v > max) {
    console.error(`[配置错误] ${name} 必须是 ${min}~${max} 的数字，收到: ${JSON.stringify(raw)}`);
    process.exit(2);
  }
  return v;
};
const PORT = numConfig("SYGJ_PORT/--port", arg("--port", process.env.SYGJ_PORT || ""), 8787, 1, 65535);
const CDP_PORT = numConfig("SYGJ_CDP_PORT", process.env.SYGJ_CDP_PORT || "", 9222, 1, 65535);
const CDP_HOST = process.env.SYGJ_CDP_HOST || "127.0.0.1";
const API_TOKEN = argStr("--token", process.env.SYGJ_API_TOKEN);
// 静默超时：多久没收到任何上游事件才算挂了（滚动计时，任何事件都会重置）。
const TIMEOUT_MS = numConfig("SYGJ_TIMEOUT_MS", process.env.SYGJ_TIMEOUT_MS || "", 300000);
// 交互宽限：上游提问（问答/权限/选择）后等待应答的上限，到点才取消。
const INTERACTION_TIMEOUT_MS = numConfig("SYGJ_INTERACTION_TIMEOUT_MS", process.env.SYGJ_INTERACTION_TIMEOUT_MS || "", 900000);
// 单轮绝对上限：无论多活跃，超过即取消（防止永远跑下去）。
const MAX_TURN_MS = numConfig("SYGJ_MAX_TURN_MS", process.env.SYGJ_MAX_TURN_MS || "", 3600000);
/**
 * 工具执行期的静默上限（独立于 SYGJ_TIMEOUT_MS）。
 * 实测（2026-11-19，sleep 60 的真实 bash 调用）：工具窗口 60s 内页面侧只收到 4 条 traceSpan，
 * 且全在窗口开头 +0..9ms，下一次事件要等工具结束才到 —— 也就是说**工具执行期间上游完全静默**。
 * 因此不能拿滚动静默超时判断“工具是否还活着”，必须给一个足够长的独立窗口。
 * 生意管家自身 bash 工具最长 600s，这里默认 900s 留出余量。
 */
const TOOL_TIMEOUT_MS = numConfig("SYGJ_TOOL_TIMEOUT_MS", process.env.SYGJ_TOOL_TIMEOUT_MS || "", 900000);
// 静默/交互计时改为单只 watchdog 周期检查 deadline：事件只改数值，不再每个 chunk 重建 setTimeout（SY-11）。
// 刻度取三段窗口最小值的 1/4，上限 1s；测试用短超时（1.5s）时约 375ms 粒度，超时点最多滞后一个刻度。
const WATCHDOG_TICK_MS = Math.max(20, Math.min(1000, Math.floor(Math.min(TIMEOUT_MS, INTERACTION_TIMEOUT_MS, TOOL_TIMEOUT_MS) / 4)));
// SSE 注释心跳间隔（毫秒；0 关闭）。工具执行期上游可静默最长 TOOL_TIMEOUT_MS（900s），
// 而 ask.mjs --stream 默认 600s 无数据即判空闲超时；心跳让连接与客户端计时器保持活跃（SY-4）。
const SSE_KEEPALIVE_MS = numConfig("SYGJ_SSE_KEEPALIVE_MS", process.env.SYGJ_SSE_KEEPALIVE_MS || "", 15000, 0);
// 历史预算（SY-12）：总字符上限 + 单条上限（0 = 不限制）。从最近往前保留，超出单条截断并加标记。
const HISTORY_MAX_CHARS = numConfig("SYGJ_HISTORY_MAX_CHARS", process.env.SYGJ_HISTORY_MAX_CHARS || "", 100000, 0);
const HISTORY_ITEM_MAX_CHARS = numConfig("SYGJ_HISTORY_ITEM_MAX_CHARS", process.env.SYGJ_HISTORY_ITEM_MAX_CHARS || "", 20000, 0);
// 显式复用 session 时默认不再重发 messages 历史（上游会话自身已有上下文）；=1 恢复旧行为（总是重发）。
const REUSE_SESSION_HISTORY = /^(1|true|yes)$/i.test(String(process.env.SYGJ_REUSE_SESSION_HISTORY || "").trim());
// 取消确认时限：发出 session.cancel 后等旧轮终态的最长时间，期间同 session 不允许开新轮（防止迟到事件串轮）。
const CANCEL_GRACE_MS = numConfig("SYGJ_CANCEL_GRACE_MS", process.env.SYGJ_CANCEL_GRACE_MS || "", 10000);
// 全局活跃轮次上限：生意管家是单窗口执行体，过多并发只会互相拖垮。
const MAX_ACTIVE_TURNS = numConfig("SYGJ_MAX_ACTIVE_TURNS", process.env.SYGJ_MAX_ACTIVE_TURNS || "", 8);
// CDP 心跳：定期 evaluate 一个平凡表达式探活，检测半开连接（应用被强杀/网络栈僵住）。
// 0 = 关闭。连续失败才判定断连，避免一次页面卡顿就误杀在途轮次。
const HEARTBEAT_MS = numConfig("SYGJ_HEARTBEAT_MS", process.env.SYGJ_HEARTBEAT_MS || "", 30000, 0);
const HEARTBEAT_MAX_FAILS = numConfig("SYGJ_HEARTBEAT_MAX_FAILS", process.env.SYGJ_HEARTBEAT_MAX_FAILS || "", 2);
// SSE 是否把思考过程作为 reasoning_content 流出（DeepSeek 风格，多数客户端兼容）。
const STREAM_THINKING = process.env.SYGJ_STREAM_THINKING !== "0";
// 非空时，上游提问自动以该文本应答（无人值守场景）；默认关。
const AUTO_ANSWER = String(process.env.SYGJ_AUTO_ANSWER || "").trim();
// 默认工作目录覆盖：设置后所有未显式指定 work_dir 的请求都用它（而不是生意管家全局配置）。
// 场景：测试/自动化会话集中在一个项目目录，避免每次出目录读写都触发权限确认。
const WORKDIR_DEFAULT = argStr("--workdir", process.env.SYGJ_WORKDIR);
const AUTO_APPROVE =
  argv.includes("--auto-approve") || process.env.SYGJ_AUTO_APPROVE === "1" || process.env.SYGJ_AUTO_APPROVE === "true";
const DEBUG = argv.includes("--debug");
// 调试端点（eval/shot/selftest/targets）默认关闭：它们是“在生意管家页面执行任意 JS”的等价能力，
// 一旦浏览器跨站 GET 可达就是本机接管通道。需要时显式 SYGJ_DEBUG=1 打开，且强制要求 token。
const DEBUG_ENDPOINTS = process.env.SYGJ_DEBUG === "1" || process.env.SYGJ_DEBUG === "true";
// 截图输出目录：收敛到单一来源，避免把任意文件名写进项目根（覆盖源码）。
const SHOT_DIR = path.resolve(process.cwd(), "shots");
const APP_NAME = "sygj2api/0.3.0";
// 页面侧桥版本号。改动 onNotification 过滤规则（WANTED/兜底正则）时必须 bump，
// 否则页面残留旧闭包：window.__sygjBridgeInstalled 为 true 会让 _installBridge 跳过重装，
// 导致新规则（如 request.userQuestion 交互转发）在旧页面上永不生效。
const BRIDGE_VERSION = "4";
// 兜底模型表：真实目录从生意管家云端拉（见 CdpPage.getModelCatalog），拉不到时才用这份。
// 这三个 id 与平台内部 id 体系一致（advanced=Qwen3.8-Max，balanced=均衡，internal-general=内部辅助）。
const FALLBACK_MODELS = [
  { id: "advanced", label: "Qwen3.8-Max（通义千问·高级）" },
  { id: "balanced", label: "均衡（通义千问）" },
];
const log = (...a) => console.log(new Date().toISOString(), ...a);
const dbg = (...a) => DEBUG && console.log(new Date().toISOString(), "[debug]", ...a);

// --------------------------- CDP 连接层 -----------------------------
class CdpPage {
  constructor() {
    this.ws = null;
    this.connected = false;
    this.target = null;
    this.nextId = 1;
    this.pending = new Map();
    this.connecting = null;
    this.onBinding = null;
    this.onNotify = null;
    // 桥已在本连接上验证过的稳态标记：避免每个请求都做 2 次串行 CDP evaluate 探测。
    // 连接断开 / 页面导航 / 主动重连时失效。
    this.bridgeVerified = false;
    this.heartbeatTimer = null;
    this.heartbeatFails = 0;
    // 连接永久断开（非主动重连）时的回调：用于及时终结在途轮次，而不是等 300s 静默超时。
    this.onDisconnect = null;
  }

  /** 启动定时探活：检测半开连接，连续失败才断开让下次请求重连。进程生命周期内只启动一次。 */
  startHeartbeat() {
    if (!HEARTBEAT_MS || this.heartbeatTimer) return;
    let inFlight = false;
    this.heartbeatTimer = setInterval(async () => {
      if (!this.connected || !this.ws || inFlight) return;
      inFlight = true;
      try {
        await this.evaluate("1", 5000);
        this.heartbeatFails = 0;
      } catch (e) {
        if (!this.connected) return;
        this.heartbeatFails++;
        if (this.heartbeatFails < HEARTBEAT_MAX_FAILS) {
          dbg(`CDP 心跳失败（第 ${this.heartbeatFails} 次，继续观察）:`, e.message);
          return;
        }
        dbg("CDP 心跳连续失败，断开重连:", e.message);
        this.dropConnection("CDP 心跳失败，连接已断开");
      } finally {
        inFlight = false;
      }
    }, HEARTBEAT_MS);
    this.heartbeatTimer.unref?.();
  }

  /**
   * 主动丢弃当前连接：关闭 socket、拒绝 pending、清理桥标记，并（可选）通知上层终结在途轮次。
   * 不自动重连——下一次请求的 ensure() 会重建。
   * notify=false 用于“主动重连重装桥”这种还没有在途轮次的场景。
   */
  dropConnection(reason, { notify = true } = {}) {
    const ws = this.ws;
    this.connected = false;
    this.bridgeVerified = false;
    this.heartbeatFails = 0;
    this.ws = null;
    try {
      ws?.close();
    } catch {}
    this._failAll(new Error(reason));
    if (!notify) return;
    try {
      this.onDisconnect?.(reason);
    } catch (e) {
      dbg("onDisconnect 处理异常:", e.message);
    }
  }


  async findTarget() {
    let list;
    try {
      const res = await fetch(`http://${CDP_HOST}:${CDP_PORT}/json/list`, { signal: AbortSignal.timeout(4000) });
      list = await res.json();
    } catch {
      throw Object.assign(
        new Error(`连不上 CDP ${CDP_HOST}:${CDP_PORT}：生意管家可能没在运行，或启动时没带 --remote-debugging-port。`),
        { statusCode: 503 }
      );
    }
    const pages = list.filter((t) => t.type === "page" && t.webSocketDebuggerUrl);
    const isLogin = (t) => /native-login|login/i.test(String(t.url));
    // 优先取已进入会话的聊天页（/chat/<id>），其次是主页面；登录页只是 MTOP 登录/刷新用的，
    // 不能拿它当执行目标（原生登录窗口开着时它也是 sygj:// 页面）。
    return (
      pages.find((t) => /^sygj:\/\/sygj\.taobao\.com\/chat\//.test(String(t.url))) ||
      pages.find((t) => !isLogin(t) && String(t.url).startsWith("sygj://sygj.taobao.com/")) ||
      null
    );
  }

  async ensure() {
    if (this.connected) return this;
    if (this.connecting) return this.connecting;
    this.connecting = this._connect().finally(() => (this.connecting = null));
    return this.connecting;
  }

  async _connect() {
    const target = await this.findTarget();
    if (!target) {
      throw new Error(
        `未找到生意管家页面（CDP ${CDP_HOST}:${CDP_PORT}）。请先带 --remote-debugging-port=${CDP_PORT} 启动生意管家。`
      );
    }
    const ws = await new Promise((resolve, reject) => {
      const socket = new WebSocket(target.webSocketDebuggerUrl);
      const timer = setTimeout(() => {
        try { socket.close(); } catch {}
        reject(new Error("CDP WebSocket 连接超时"));
      }, 8000);
      socket.addEventListener("open", () => {
        clearTimeout(timer);
        resolve(socket);
      });
      socket.addEventListener("error", () => {
        clearTimeout(timer);
        reject(new Error("CDP WebSocket 连接失败"));
      });
      socket.addEventListener("message", (ev) => this._onMessage(ev, socket));
      // 旧连接的 close/迟到消息可能晚于新连接建立才到达（ensureBridge 主动重连时必然遇到），
      // 必须用连接身份守卫，否则陈旧事件会清掉新连接的 connected/ws 并误杀在途调用。
      socket.addEventListener("close", () => {
        if (this.ws && this.ws !== socket) return;
        this.connected = false;
        this.bridgeVerified = false;
        this.ws = null;
        this._failAll(new Error("CDP 连接已断开（生意管家可能已关闭或页面刷新）"));
        try {
          this.onDisconnect?.("CDP 连接已断开");
        } catch (e) {
          dbg("onDisconnect 处理异常:", e.message);
        }
      });
    });
    this.ws = ws;
    this.target = target;
    this.connected = true;
    this.heartbeatFails = 0;
    // 初始化失败必须回滚，否则 connected=true 会让 ensure() 永久短路，只能靠偶发失败自愈。
    try {
      await this.send("Runtime.enable");
      // 同一页面重复 addBinding 会报 "Binding already exists"（重连时会遇到），只忽略这一种。
      await this.send("Runtime.addBinding", { name: "__sygjBridge" }).catch((e) => {
        if (!/already exists/i.test(e.message)) throw e;
        dbg("addBinding:", e.message);
      });
      const installed = await this._installBridge();
      // 只有真正装好桥才算 verified；登录页返回 no-agent-api 时必须保持 false，
      // 否则 /health 会谎报健康、ensureBridge 也会永久跳过重装探测。
      this.bridgeVerified = installed === "already" || installed === "installed" || installed === "reinstalled";
    } catch (e) {
      this.connected = false;
      this.bridgeVerified = false;
      this.ws = null;
      try { ws.close(); } catch {}
      this._failAll(e);
      throw e;
    }
    log(`CDP 已连接: ${target.url}`);
    return this;
  }

  _onMessage(ev, ws) {
    // 迟到消息可能来自已被替换的旧连接（ensureBridge 重连时），忽略以免误伤新连接状态。
    if (ws && this.ws && this.ws !== ws) return;
    let msg;
    try {
      msg = JSON.parse(String(ev.data));
    } catch {
      return;
    }
    if (msg.id && this.pending.has(msg.id)) {
      const p = this.pending.get(msg.id);
      this.pending.delete(msg.id);
      msg.error ? p.reject(new Error(`CDP ${msg.error.code}: ${msg.error.message}`)) : p.resolve(msg.result);
      return;
    }
    if (msg.method === "Runtime.bindingCalled" && msg.params?.name === "__sygjBridge") {
      try {
        const data = JSON.parse(msg.params.payload);
        this.onBinding?.(data);
      } catch (e) {
        dbg("binding parse fail", e.message);
      }
      return;
    }
    if (msg.method === "Runtime.executionContextsCleared" || msg.method === "Inspector.detached") {
      // 页面刷新/导航：旧 socket 已完成使命。不关闭会一直泄漏到对端超时，
      // 且 pending 里的调用只能各自等 20~30s 慢失败。
      if (this.ws === ws || !ws) {
        this.dropConnection("页面已刷新，CDP 执行上下文已清除");
      }
      return;
    }
    if (msg.method === "Runtime.exceptionThrown") {
      dbg("page exception", JSON.stringify(msg.params?.exceptionDetails?.text || "").slice(0, 200));
    }
  }

  _failAll(err) {
    for (const [, p] of this.pending) p.reject(err);
    this.pending.clear();
  }

  send(method, params = {}, timeoutMs = 20000) {
    if (!this.ws || !this.connected) return Promise.reject(new Error("CDP 未连接"));
    const id = this.nextId++;
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        if (this.pending.delete(id)) reject(new Error(`CDP 调用超时: ${method}`));
      }, timeoutMs);
      this.pending.set(id, {
        resolve: (v) => { clearTimeout(timer); resolve(v); },
        reject: (e) => { clearTimeout(timer); reject(e); },
      });
      try {
        this.ws.send(JSON.stringify({ id, method, params }));
      } catch (e) {
        // 同步抛错时必须立即清 pending，否则要等满 timeout 才释放。
        this.pending.delete(id);
        clearTimeout(timer);
        reject(new Error(`CDP 发送失败: ${e.message}`));
      }
    });
  }

  /** 在页面主世界执行表达式（awaitPromise），返回 JSON 化结果。 */
  async evaluate(expression, timeoutMs = 20000) {
    const r = await this.send(
      "Runtime.evaluate",
      { expression, returnByValue: true, awaitPromise: true, userGesture: true },
      timeoutMs
    );
    if (r.exceptionDetails) {
      const desc = r.exceptionDetails.exception?.description || r.exceptionDetails.text || "页面脚本异常";
      throw new Error(String(desc).split("\n")[0]);
    }
    return r.result?.value;
  }

  /** 安装页面侧桥：转发关心的 notification 到 Node 侧。 */
  async _installBridge() {
    const expr = `(() => {
      const WANTED = new Set([
        "update.sessionStart","update.sessionEnd","update.messageChunk","update.tokenUsage",
        "update.sessionTitle","update.followUpQuestions","update.runnerLifecycle",
        "update.thoughtChunk","update.processingStatus","update.contextUsage","update.llmAttempt",
        "update.toolCall","update.toolCallGenerating","update.toolCallResult",
        "update.permissionRequest","update.permissionReview","update.permissionSettled",
        "update.userQuestion","update.userQuestionTimeout","update.skillPermissionBlock",
        "update.productSelectRequest","update.imageSelectRequest","update.videoSelectRequest",
        "update.fileSelectRequest","update.planApprovalRequest","update.batchJobApprovalRequest",
        "update.error","update.runError","update.agentError","update.sessionError",
        "update.messageArtifactsReady"
      ]);
      // 只用于“上游还活着”的判定，不转发完整 payload（span 里可能带完整提示词/输出）。
      const LIVENESS = new Set(["update.traceSpan","update.performanceMetric","update.performanceReceipt"]);
      const BRIDGE_VERSION = ${JSON.stringify(BRIDGE_VERSION)};
      if (!window.electronAPI || !window.electronAPI.agent) return "no-agent-api";
      // binding 还没就绪时安装回调会静默失效（事件全丢、只能等超时），必须显式失败。
      if (typeof window.__sygjBridge !== "function") return "no-binding";
      // 版本一致才算已装好；旧版桥（如缺兜底正则、丢 request.userQuestion）必须重装。
      if (window.__sygjBridgeInstalled && window.__sygjBridgeVersion === BRIDGE_VERSION) return "already";
      const stale = !!window.__sygjBridgeInstalled;
      // 先摘掉旧监听，避免新旧桥叠加导致 WANTED 内事件被重复转发。
      try { window.__sygjBridgeOff && window.__sygjBridgeOff(); } catch (e) {}
      window.__sygjBridgeOff = window.electronAPI.agent.onNotification(function (method, params) {
        try {
          const name = String(method);
          // 活性事件只报“收到”，不序列化整个 span。
          if (LIVENESS.has(name)) {
            window.__sygjBridge(JSON.stringify({ m: name, liveness: true, p: JSON.stringify({
              sessionId: params && params.sessionId || "",
              traceId: params && params.traceId || ""
            }) }));
            return;
          }
          // 兜底正则要前缀无关：实测提问走 request.userQuestion（非 update.userQuestion），
          // 权限走 request.permission/permissionReview，选择类走 request.*Select*。仅靠 WANTED 精确名会漏。
          if (!WANTED.has(name) && !/interaction|permission|approval|userQuestion|select|error/i.test(name)) return;
          window.__sygjBridge(JSON.stringify({ m: name, p: typeof params === "string" ? params : JSON.stringify(params) }));
        } catch (e) {}
      });
      // 订阅成功后才置位，避免登录页（electronAPI 未就绪）被误判为已安装。
      window.__sygjBridgeVersion = BRIDGE_VERSION;
      window.__sygjBridgeInstalled = true;
      return stale ? "reinstalled" : "installed";
    })()`;
    const r = await this.evaluate(expr);
    dbg("bridge:", r);
    return r;
  }

  async ensureBridge() {
    await this.ensure();
    // 稳态短路：本连接上已验证过桥且仍连接，直接返回，省去每请求 2 次串行 evaluate。
    // 页面刷新/导航会发 executionContextsCleared 清标记，主动重连路径也会清，故短路是安全的。
    if (this.bridgeVerified) return;
    // 页面可能刷新/导航丢失桥，或残留旧版桥（版本不符）；每次发送前做一次幂等检查。
    const ok = await this.evaluate(
      `window.__sygjBridgeInstalled === true && window.__sygjBridgeVersion === ${JSON.stringify(BRIDGE_VERSION)} && !!window.electronAPI?.agent?.send`
    );
    if (ok) {
      this.bridgeVerified = true;
      return;
    }
    // binding 与订阅接口还在，只需重装 JS 桥（旧版/过滤规则变更），无需拆 CDP 连接。
    const canReinstall = await this
      .evaluate("typeof window.__sygjBridge === 'function' && !!window.electronAPI?.agent?.onNotification")
      .catch(() => false);
    if (canReinstall) {
      const r = await this._installBridge();
      dbg("bridge reinstall:", r);
      if (r === "already" || r === "installed" || r === "reinstalled") {
        this.bridgeVerified = true;
        return;
      }
      // no-binding：页面里的 __sygjBridge 还在但 CDP binding 丢了，只能拆连接重装。
    }
    // 真丢了（页面刷新/导航）就重连重装（重连会重新 addBinding + 安装桥）。
    // 此时还没有在途轮次（ensureBridge 在 prompt 之前），不必惊动 onDisconnect。
    this.bridgeVerified = false;
    this.dropConnection("桥丢失，主动重连", { notify: false });
    await this.ensure();
    const installed = await this.evaluate(
      `window.__sygjBridgeInstalled === true && window.__sygjBridgeVersion === ${JSON.stringify(BRIDGE_VERSION)}`
    );
    if (!installed) {
      throw Object.assign(
        new Error(
          `生意管家页面尚未就绪（${this.target?.url || "unknown"}）：window.electronAPI.agent 不可用，可能还停在登录页。`
        ),
        { statusCode: 503 }
      );
    }
    this.bridgeVerified = true;
  }

  /**
   * 发送一轮 prompt。
   * traceId 是跨轮隔离的关键：renderer 真实调用也带 traceId，本网关用它给每轮打上代次，
   * 从而能丢弃旧轮迟到的事件（同 session 复用时的串文根因）。
   */
  async prompt(sessionId, content, history, workDir, traceId) {
    const params = { sessionId, content, plainQuery: content };
    if (traceId) params.traceId = traceId;
    if (Array.isArray(history) && history.length) params.history = history;
    // 不传 workDir 时生意管家的 bash/文件类工具会直接报「工作目录未设置」。
    if (typeof workDir === "string" && workDir.trim()) params.workDir = workDir.trim();
    const payload = JSON.stringify(params);
    const expr = `window.electronAPI.agent.send("session.prompt", ${payload}).then(
      (r) => JSON.stringify({ ok: true, result: r }),
      (e) => JSON.stringify({ ok: false, error: String((e && e.message) || e) })
    )`;
    const raw = await this.evaluate(expr, 30000);
    let out;
    try {
      out = JSON.parse(raw);
    } catch {
      throw new Error(`session.prompt 返回无法解析: ${String(raw).slice(0, 200)}`);
    }
    if (!out.ok) throw new Error(out.error || "session.prompt 被拒绝");
    return out.result;
  }

  /** 取消上游本轮（超时/客户端断开时用，避免生意管家继续空跑）。 */
  async cancel(sessionId, reason = "api_cancel", actor = "api") {
    const payload = JSON.stringify({ sessionId, reason, actor });
    const expr = `window.electronAPI.agent.send("session.cancel", ${payload}).then(
      () => "ok",
      (e) => "err:" + String((e && e.message) || e)
    )`;
    return this.evaluate(expr, 15000).catch((e) => `err:${e.message}`);
  }

  /** 读生意管家的全局工作目录（config.get().workDir），带 60s 缓存。 */
  async getDefaultWorkDir() {
    const now = Date.now();
    if (this._workDirCache && now - this._workDirCache.at < 60000) return this._workDirCache.value;
    let value = "";
    try {
      value = await this.evaluate(
        `window.electronAPI.config.get().then(
          (c) => (c && typeof c.workDir === "string" ? c.workDir : ""),
          () => ""
        )`,
        8000
      );
    } catch (e) {
      dbg("读取 workDir 失败:", e.message);
    }
    value = typeof value === "string" ? value.trim() : "";
    this._workDirCache = { at: now, value };
    return value;
  }

  /**
   * 读生意管家的真实模型目录（云端下发，含展示名/分组/上下文窗口），带 5 分钟缓存。
   * 来源：mtop.taobao.next.gateway.model.config.get（renderer 的 mtop 通道带登录态）。
   * routes = 用户可选模型；internalRoutes = 内部辅助/审批模型（不对外展示）。
   */
  async getModelCatalog() {
    const now = Date.now();
    // 成功结果缓存 5 分钟；失败只做 5 秒退避——否则启动瞬间 CDP 还没连上时的一次失败
    // 会把 null 缓存住，之后 5 分钟都只能返回兜底表。
    if (this._catalogCache && now - this._catalogCache.at < (this._catalogCache.value ? 300000 : 5000)) {
      return this._catalogCache.value;
    }
    let catalog = null;
    try {
      const raw = await this.evaluate(
        `window.electronAPI.mtop.request({
          api: "mtop.taobao.next.gateway.model.config.get",
          data: {}, v: "1.0", type: "GET", timeout: 15000
        }).then(
          (r) => JSON.stringify(r),
          (e) => JSON.stringify({ error: String((e && e.message) || e) })
        )`,
        20000
      );
      const parsed = typeof raw === "string" ? JSON.parse(raw) : raw;
      const result = parsed?.data?.data?.result || parsed?.result || null;
      if (result && Array.isArray(result.routes)) {
        const mapModel = (m) => ({
          id: m.id,
          displayName: m.displayName || m.name || m.id,
          description: m.description || null,
          contextWindow: m.contextWindow ?? null,
          maxTokens: m.defaultParams?.maxTokens ?? null,
          fallbackModel: m.fallbackModel ?? null,
          sortOrder: m.sortOrder ?? null,
          // 计费倍率：越高越贵（flagship=2.4 是目前最高的）
          creditMultiplier: m.creditMultiplier ?? null,
          badgeText: m.badgeText || null,
          badgeColor: m.badgeColor || null,
          // 平台内部抽象 id → 历史/别名 id（如 flagship ← glm-5.3/glm-5/glm-5.1，extreme）
          legacyBindingIds: Array.isArray(m.legacyBindingIds) ? m.legacyBindingIds : [],
          selectionAliasIds: Array.isArray(m.selectionAliasIds) ? m.selectionAliasIds : [],
          enabled: m.enabled ?? null,
        });
        const mapGroup = (g) => ({
          group: g.displayName || g.modelPattern || "",
          pattern: g.modelPattern || null,
          internal: false,
          models: (g.models || []).map(mapModel),
        });
        const internal = (result.internalRoutes || []).map((g) => ({ ...mapGroup(g), internal: true }));
        catalog = {
          defaultModelId: result.defaultModelId || null,
          groups: [...internal, ...(result.routes || []).map(mapGroup)].filter((g) => g.models.length > 0),
          fetchedAt: new Date().toISOString(),
        };
      } else if (parsed?.error) {
        dbg("模型目录接口报错:", parsed.error);
      }
    } catch (e) {
      dbg("读取模型目录失败:", e.message);
    }
    this._catalogCache = { at: now, value: catalog };
    return catalog;
  }

  /** 按交互类型分派应答。签名来自 preload（agent.respond*）。 */
  async respondInteraction(kind, requestId, payload = {}, ctx = {}) {
    const S = JSON.stringify;
    const sid = ctx.sessionId ? `, ${S(ctx.sessionId)}` : "";
    const sandbox = ctx.sandboxId ? S(ctx.sandboxId) : "undefined";
    const agentCode = ctx.agentCode ? S(ctx.agentCode) : "undefined";
    // 注意：这里必须内联【JS 字面量】而不是 JSON 字符串。
    // 上游 preload 签名是 respondUserQuestion(requestId, answers: object, ...)，
    // 主进程还对 answers 做 Object.keys()；传字符串会让回答静默失效。
    const asLiteral = (v) => JSON.stringify(v);
    const bool = (v) => (v === true ? "true" : "false");
    let expr;
    switch (kind) {
      case "permission":
        expr = `window.electronAPI.agent.respondPermission(${S(requestId)}, ${bool(payload.granted)}${ctx.sessionId ? ", undefined, undefined, " + S(ctx.sessionId) : ""})`;
        break;
      case "userQuestion": {
        // answers 形如 { "问题文本": "回答" }；传 text 时包装成单问题对象。
        const answers = payload.answers && typeof payload.answers === "object" && !Array.isArray(payload.answers)
          ? payload.answers
          : { [String(payload.questionKey || "question")]: String(payload.text ?? "") };
        expr = `window.electronAPI.agent.respondUserQuestion(${S(requestId)}, ${asLiteral(answers)}, ${sandbox}, [], ${agentCode}${ctx.sessionId ? ", " + S(ctx.sessionId) : ""})`;
        break;
      }
      case "productSelect":
      case "imageSelect":
      case "videoSelect": {
        const fn = { productSelect: "respondProductSelect", imageSelect: "respondImageSelect", videoSelect: "respondVideoSelect" }[kind];
        const selected = Array.isArray(payload.selected) ? payload.selected : [];
        expr = `window.electronAPI.agent.${fn}(${S(requestId)}, ${asLiteral(selected)}, ${bool(payload.skip)}, ${sandbox}, ${agentCode})`;
        break;
      }
      case "fileSelect": {
        const files = Array.isArray(payload.files) ? payload.files : [];
        expr = `window.electronAPI.agent.respondFileSelect(${S(requestId)}, ${asLiteral(files)}, ${bool(payload.skip)}, ${sandbox}, ${agentCode}${ctx.sessionId ? ", " + S(ctx.sessionId) : ""})`;
        break;
      }
      case "planApproval":
        expr = `window.electronAPI.agent.respondPlanApproval(${S(requestId)}, ${bool(payload.approved)}, ${S(String(payload.feedback ?? ""))}${ctx.sessionId ? ", " + S(ctx.sessionId) : ""})`;
        break;
      case "batchJobApproval":
        expr = `window.electronAPI.agent.respondBatchJobApproval(${S(requestId)}, ${bool(payload.approved)}${ctx.sessionId ? ", " + S(ctx.sessionId) : ""})`;
        break;
      default:
        return `err:unknown interaction kind: ${kind}`;
    }
    // respondPermission 等会以 {success:false} 这种「resolved 但被拒」的形状返回（如 requestId 已失效），
    // 必须识别为失败，否则调用方拿到假成功、轮次依旧卡住。
    return this.evaluate(
      `${expr}.then(
        (r) => (r && typeof r === "object" && r.success === false) ? "err:rejected_by_agent_core: " + JSON.stringify(r) : "ok",
        (e) => "err:" + String((e && e.message) || e)
      )`,
      15000
    ).catch((e) => `err:${e.message}`);
  }

  status() {
    return {
      connected: this.connected,
      page: this.target ? { url: this.target.url, title: this.target.title } : null,
    };
  }
}

// ------------------------- 会话/轮次管理 ----------------------------
const page = new CdpPage();
const turns = new Map(); // sessionId -> 活跃 turn
// 取消后的收尾窗口：旧轮的迟到事件可能没有 traceId（真实抓包里 messageChunk 就没有），
// 只能靠“同 session 在取消后短暂禁止开新轮”来隔离，避免串文。
const draining = new Map(); // sessionId -> { since, turnId }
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
  if (cancelReason) {
    draining.set(turn.sessionId, { since: Date.now(), turnId: turn.turnId });
    page
      .cancel(turn.sessionId, cancelReason)
      .then((r) => {
        log("已取消上游:", turn.sessionId, cancelReason, r);
        // 取消确认后才放开；即便上游不认，CANCEL_GRACE_MS 后也会放开。
        if (draining.get(turn.sessionId)?.turnId === turn.turnId) draining.delete(turn.sessionId);
      })
      .catch(() => {});
    setTimeout(() => {
      if (draining.get(turn.sessionId)?.turnId === turn.turnId) draining.delete(turn.sessionId);
    }, CANCEL_GRACE_MS)?.unref?.();
  }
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
    // 无活跃轮次的事件：只可能是迟到/界面自有会话，直接丢弃（但仍然不报错）。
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

// --------------------------- HTTP 服务 ------------------------------
function json(res, status, body, extraHeaders = {}) {
  if (res.writableEnded || res.destroyed) return;
  const data = JSON.stringify(body);
  try {
    res.writeHead(status, {
      "content-type": "application/json; charset=utf-8",
      "content-length": Buffer.byteLength(data),
      ...extraHeaders,
    });
    res.end(data);
  } catch {
    // 客户端在写之前已断开：静默丢弃，不要让 ERR_STREAM_DESTROYED 冒泡。
  }
}

function errBody(message, type = "sygj_error", code = null) {
  return { error: { message, type, code, param: null } };
}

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

function messageText(m) {
  if (typeof m.content === "string") return m.content;
  if (Array.isArray(m.content)) {
    return m.content
      .map((part) => {
        if (typeof part === "string") return part;
        if (part?.type === "text" || part?.type === "input_text") return part.text || "";
        if (part?.type === "image_url") return `[图片] ${part.image_url?.url || ""}`.trim();
        return "";
      })
      .filter(Boolean)
      .join("\n");
  }
  return "";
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

function sseHead(res) {
  res.writeHead(200, {
    "content-type": "text/event-stream; charset=utf-8",
    "cache-control": "no-cache, no-transform",
    connection: "keep-alive",
    "x-accel-buffering": "no",
  });
}

function sseSend(res, obj) {
  res.write(`data: ${typeof obj === "string" ? obj : JSON.stringify(obj)}\n\n`);
}

/**
 * history 字符预算：从最近往前保留，单条超 itemMax 截断并加标记，总字符超 maxChars 丢弃更早条目
 * （最近一条自身就超总预算时截断到 budget）。maxChars / itemMax 为 0 表示不限制。
 */
function budgetHistory(list, maxChars = HISTORY_MAX_CHARS, itemMax = HISTORY_ITEM_MAX_CHARS) {
  const marker = "…[截断]";
  const out = [];
  let total = 0;
  for (let i = list.length - 1; i >= 0; i--) {
    let text = String(list[i].content ?? "");
    if (itemMax > 0 && text.length > itemMax) text = text.slice(0, itemMax) + marker;
    if (maxChars > 0 && total + text.length > maxChars) {
      if (out.length) break;
      text = text.slice(0, Math.max(0, maxChars - marker.length)) + marker;
    }
    out.push({ role: list[i].role, content: text });
    total += text.length;
  }
  return out.reverse();
}

/** 把 OpenAI 的 messages 转成生意管家的 history（不含最后一条 user）。 */
function buildHistory(messages, lastUser) {
  const idx = messages.lastIndexOf(lastUser);
  const prior = idx === -1 ? [] : messages.slice(0, idx);
  const history = [];
  for (const m of prior) {
    if (m.role !== "user" && m.role !== "assistant") continue;
    const text = messageText(m).trim();
    if (!text) continue;
    history.push({ role: m.role, content: text });
  }
  // 只保留最近 40 条，再按总字符/单条预算从最近向前裁剪，避免超长历史直接塞给上游。
  return budgetHistory(history.slice(-40));
}

/** 客户端提前断开：本轮已无人接收，及时中止上游，别让生意管家空跑。 */
function abortUpstreamIfPending(turn, reason = "client_closed", { force = false } = {}) {
  if (!turn || turn.done) return;
  // 交互等待时网关会主动结束 HTTP 响应（408）而让轮次继续存活，这次 close 是预期行为，
  // 不能当成客户端放弃；流式路径由调用方用 force 覆盖（流不结束，close 一定是真断开）。
  if (turn.httpWaitReleased && !force) return;
  finishTurn(turn, "客户端已断开", 499, FAILED_STATUS.CLIENT_CLOSED, reason);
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
  const history = explicitSession && !REUSE_SESSION_HISTORY ? [] : buildHistory(messages, lastUser);
  const workDir = String(body.work_dir || req.headers["x-sygj-workdir"] || "").trim();
  const stream = body.stream === true;
  const model = body.model || "advanced";
  const created = Math.floor(Date.now() / 1000);
  const id = `chatcmpl_${randomUUID().replace(/-/g, "")}`;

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
      res.write(`: sygj-${name} ${JSON.stringify(obj)}\n\n`);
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
          .slice(-40)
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

/**
 * 跨域策略：默认只放行无 Origin 的本机客户端（curl / SDK / 其他 agent）。
 * 浏览器页面带 Origin 一律拒绝——本服务无 token 时能读到响应就等于接管了生意管家。
 * 需要网页调用时显式设置 SYGJ_ALLOW_ORIGIN=http://localhost:5173（可用逗号分隔多个）。
 */
const ALLOWED_ORIGINS = String(process.env.SYGJ_ALLOW_ORIGIN || "")
  .split(",")
  .map((s) => s.trim())
  .filter(Boolean);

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

/** 按交互类型校验 /sygj/respond 必填字段：缺失时返回 400，避免静默拒绝权限/空应答。 */
function respondPayloadError(kind, body) {
  switch (kind) {
    case "permission":
      if (typeof body.granted !== "boolean") return "permission 交互必须传布尔 granted（true/false）";
      return null;
    case "planApproval":
    case "batchJobApproval":
      if (typeof body.approved !== "boolean") return `${kind} 交互必须传布尔 approved（true/false）`;
      return null;
    case "userQuestion": {
      const textOk = typeof body.text === "string" && body.text.trim().length > 0;
      const answersOk =
        !!body.answers &&
        typeof body.answers === "object" &&
        !Array.isArray(body.answers) &&
        Object.keys(body.answers).length > 0;
      if (!textOk && !answersOk) return "userQuestion 交互必须传非空 text 或非空对象 answers";
      return null;
    }
    case "productSelect":
    case "imageSelect":
    case "videoSelect":
      if (!Array.isArray(body.selected) && typeof body.skip !== "boolean") {
        return `${kind} 交互必须传数组 selected 或布尔 skip`;
      }
      return null;
    case "fileSelect":
      if (!Array.isArray(body.files) && typeof body.skip !== "boolean") {
        return "fileSelect 交互必须传数组 files 或布尔 skip";
      }
      return null;
    default:
      return null;
  }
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

// 端口占用/权限不足时给出可读信息，而不是让 'error' 事件把进程崩掉。
server.on("error", (e) => {
  console.error(`[启动失败] 监听 127.0.0.1:${PORT} 出错: ${e.code || e.message}`);
  process.exit(e.code === "EADDRINUSE" ? 3 : 1);
});

server.listen(PORT, "127.0.0.1", () => {
  log(`${APP_NAME} 已启动: http://127.0.0.1:${PORT}`);
  log(`CDP: ${CDP_HOST}:${CDP_PORT} | 心跳: ${HEARTBEAT_MS || "关闭"} | 模型: ${FALLBACK_MODELS.map((m) => m.id).join(", ")}（真实目录见 /v1/models）`);
  page.startHeartbeat();
  if (API_TOKEN) log("已启用本地 token 鉴权（Authorization: Bearer <token>）");
  page.ensureBridge().then(
    () => log("已连接生意管家页面，API 就绪"),
    (e) => log("暂时连不上生意管家（启动后会自动重连）:", e.message)
  );
});

// 优雅退出：先取消在途轮次的上下游，再关服务。
// 只 server.close() 就退出会让生意管家窗口里留下跑不完的会话（它的工具链还在真实执行）。
async function shutdown(signal) {
  log(`收到 ${signal}，退出`);
  const active = [...turns.values()].filter((t) => !t.done);
  if (active.length) {
    log(`取消 ${active.length} 个在途轮次的上下游:`, active.map((t) => t.sessionId.slice(0, 8)).join(","));
    await Promise.allSettled(
      active.map((t) => {
        t.done = true;
        t.status = FAILED_STATUS.CLIENT_CLOSED;
        clearTimeout(t.timer);
        clearTimeout(t.maxTimer);
        turns.delete(t.sessionId);
        return page
          .cancel(t.sessionId, "api_shutdown")
          .then((r) => log("已取消上游", t.sessionId.slice(0, 8), JSON.stringify(r).slice(0, 160)))
          .catch((e) => log("取消失败", t.sessionId.slice(0, 8), e?.message || String(e)));
      })
    );
  }
  server.close();
  process.exit(0);
}
process.on("SIGINT", () => void shutdown("SIGINT"));
process.on("SIGTERM", () => void shutdown("SIGTERM"));
process.on("unhandledRejection", (e) => log("unhandledRejection:", e?.message || e));
