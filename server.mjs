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
import path from "node:path";
// 失败终态常量与 ask.mjs 共享（ask 的 result/--wait 依赖同一集合停止轮询）。新增失败终态只改 lib/constants.mjs。
import { FAILED_STATUS } from "./lib/constants.mjs";
import { CdpPage } from "./lib/cdp-page.mjs";
import { createTurnManager } from "./lib/turns.mjs";
import { createHttpServer } from "./lib/http-router.mjs";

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
// 取消保守窗口（SY-13）：取消 ack 后继续等待旧轮终态的最长时间；终态到达可提前放开，硬上限仍为 CANCEL_GRACE_MS。
// 默认 3000ms 偏保守（旧轮迟到事件可能没有 traceId）；设为 0 恢复「ack 即放开」旧语义。
const CANCEL_DRAIN_MS = numConfig("SYGJ_CANCEL_DRAIN_MS", process.env.SYGJ_CANCEL_DRAIN_MS || "", 3000, 0);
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


// 跨域白名单：默认只放行无 Origin 的本机客户端（curl / SDK / 其他 agent）。
const ALLOWED_ORIGINS = String(process.env.SYGJ_ALLOW_ORIGIN || "")
  .split(",")
  .map((s) => s.trim())
  .filter(Boolean);

// 依赖装配（组合根）：配置 → CDP 连接层 → 轮次状态机 → HTTP 路由。
const config = {
  port: PORT,
  cdpHost: CDP_HOST,
  cdpPort: CDP_PORT,
  apiToken: API_TOKEN,
  appName: APP_NAME,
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
  debug: DEBUG,
  debugEndpoints: DEBUG_ENDPOINTS,
  shotDir: SHOT_DIR,
  streamThinking: STREAM_THINKING,
  sseKeepaliveMs: SSE_KEEPALIVE_MS,
  historyMaxChars: HISTORY_MAX_CHARS,
  historyItemMaxChars: HISTORY_ITEM_MAX_CHARS,
  reuseSessionHistory: REUSE_SESSION_HISTORY,
  heartbeatMs: HEARTBEAT_MS,
  heartbeatMaxFails: HEARTBEAT_MAX_FAILS,
  bridgeVersion: BRIDGE_VERSION,
  fallbackModels: FALLBACK_MODELS,
  allowedOrigins: ALLOWED_ORIGINS,
};

const page = new CdpPage({
  cdpHost: CDP_HOST,
  cdpPort: CDP_PORT,
  heartbeatMs: HEARTBEAT_MS,
  heartbeatMaxFails: HEARTBEAT_MAX_FAILS,
  bridgeVersion: BRIDGE_VERSION,
  log,
  dbg,
});
const turns = createTurnManager({ page, config, log, dbg });
const server = createHttpServer({ page, turns, config, log, dbg });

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
  const active = [...turns.turns.values()].filter((t) => !t.done);
  if (active.length) {
    log(`取消 ${active.length} 个在途轮次的上下游:`, active.map((t) => t.sessionId.slice(0, 8)).join(","));
    await Promise.allSettled(
      active.map((t) => {
        t.done = true;
        t.status = FAILED_STATUS.CLIENT_CLOSED;
        turns.stopTurnWatchdog(t);
        clearTimeout(t.maxTimer);
        turns.turns.delete(t.sessionId);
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
