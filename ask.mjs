#!/usr/bin/env node
/**
 * ask.mjs — 命令行调用 sygj2api（生意管家），给 ZCode / DSH / 任何 shell 用。
 *
 * 用法:
 *   node ask.mjs "你的任务描述"                     # 提问，stdout 输出回答
 *   node ask.mjs --workdir "D:\dir" "任务描述"       # 指定工作目录
 *   node ask.mjs --session <id> "接着上一个问题"     # 复用会话
 *   node ask.mjs --stream "写个长报告"               # 流式（思考/状态走 stderr）
 *   node ask.mjs status [--session <id>]             # 查看活跃/最近轮次（含待应答交互）
 *   node ask.mjs respond --session <id> --text "A"   # 应答交互（--request 指定具体交互）
 *   node ask.mjs respond --session <id> --grant      # 批准权限
 *   node ask.mjs result --session <id> [--timeout 600000]  # 轮询直到轮次结束，输出回答
 *
 * 环境变量:
 *   SYGJ_BASE      默认 http://127.0.0.1:8787
 *   SYGJ_API_TOKEN 网关设了 token 时填
 *   SYGJ_TIMEOUT   毫秒，默认 600000（10 分钟）
 *
 * stdout 只输出回答正文（方便被别的工具消费）；诊断/思考/交互提示走 stderr。
 */
import { TERMINAL_FAILED } from "./lib/constants.mjs";

const argv = process.argv.slice(2);

// ---------- 子命令 ----------
let mode = "ask";
if (argv.length && ["status", "respond", "result"].includes(argv[0])) {
  mode = argv.shift();
}

const takeFlag = (name) => {
  const i = argv.indexOf(name);
  if (i === -1) return null;
  const v = argv[i + 1] && !argv[i + 1].startsWith("--") ? argv[i + 1] : null;
  argv.splice(i, v ? 2 : 1);
  return v;
};
const hasFlag = (name) => {
  const i = argv.indexOf(name);
  if (i === -1) return false;
  argv.splice(i, 1);
  return true;
};

const BASE = (process.env.SYGJ_BASE || "http://127.0.0.1:8787").replace(/\/+$/, "");
const TOKEN = process.env.SYGJ_API_TOKEN || "";
const TIMEOUT = Number(process.env.SYGJ_TIMEOUT || 600000);

const headers = () => {
  const h = { "content-type": "application/json" };
  if (TOKEN) h.authorization = `Bearer ${TOKEN}`;
  return h;
};

const dim = (s) => `\x1b[2m${s}\x1b[0m`;
const warn = (s) => `\x1b[33m${s}\x1b[0m`;
const die = (msg, code = 1) => {
  console.error(msg);
  process.exit(code);
};

async function api(path, opts = {}) {
  const r = await fetch(BASE + path, {
    ...opts,
    headers: { ...headers(), ...(opts.headers || {}) },
    signal: AbortSignal.timeout(opts.timeoutMs || 30000),
  });
  const txt = await r.text();
  let j = null;
  try {
    j = JSON.parse(txt);
  } catch {}
  return { status: r.status, ok: r.ok, json: j, text: txt, headers: r.headers };
}

// ---------- status / result / respond ----------
async function cmdStatus() {
  const sid = takeFlag("--session");
  const { ok, json: j, text } = await api(sid ? `/sygj/turn?session_id=${encodeURIComponent(sid)}` : "/sygj/turns");
  if (!ok) die(`失败: ${text.slice(0, 300)}`);
  console.log(JSON.stringify(j, null, 2));
}

async function cmdRespond() {
  const sid = takeFlag("--session");
  const turnId = takeFlag("--turn");
  const requestId = takeFlag("--request");
  const text = takeFlag("--text");
  const feedback = takeFlag("--feedback");
  const grant = hasFlag("--grant") || hasFlag("--approve");
  const deny = hasFlag("--deny") || hasFlag("--reject");
  const skip = hasFlag("--skip");
  const wait = hasFlag("--wait");
  const selected = takeFlag("--select");
  if (!sid) die("respond 需要 --session <id>（来自上一次输出的 [sygj] session=...）");
  const body = { session_id: sid };
  if (turnId) body.turn_id = turnId;
  if (requestId) body.request_id = requestId;
  if (text !== null) body.text = text;
  if (feedback !== null) body.feedback = feedback;
  // --approve / --grant 的语义按交互类型决定：网关只看字段名，不猜意图。
  // 这里同时给出 granted 与 approved 中的合适值由服务端按 kind 取用。
  if (grant) {
    body.granted = true;
    body.approved = true;
  }
  if (deny) {
    body.granted = false;
    body.approved = false;
  }
  if (skip) body.skip = true;
  if (selected !== null) {
    // --select 支持逗号分隔，或直接给 JSON 数组。
    let arr = null;
    try {
      const parsed = JSON.parse(selected);
      if (Array.isArray(parsed)) arr = parsed;
    } catch {}
    body.selected = arr ?? selected.split(",").map((s) => s.trim()).filter(Boolean);
  }
  const { ok, json: j, text: t } = await api("/sygj/respond", { method: "POST", body: JSON.stringify(body) });
  if (!ok) die(`应答失败: ${t.slice(0, 300)}`);
  console.error(dim(`已应答 ${j.kind} ${j.request_id}`));
  if (wait) {
    console.error(dim("等待轮次完成…"));
    const fin = await pollTurn(sid, TIMEOUT);
    printResult(fin);
  } else {
    console.error(dim(`用 node ask.mjs result --session ${sid} 获取最终结果`));
  }
}

// 所有“轮次已结束但不是正常完成”的终态：与 server.mjs 共享 lib/constants.mjs 的 TERMINAL_FAILED
//（阶段4前是手抄一份，server 新增终态时这里会漏，导致 result/--wait 空转到超时）。

async function pollTurn(sid, maxMs) {
  const deadline = Date.now() + maxMs;
  for (;;) {
    const { ok, json: j } = await api(`/sygj/turn?session_id=${encodeURIComponent(sid)}`);
    if (ok && j && (j.status === "done" || TERMINAL_FAILED.has(j.status))) {
      return j;
    }
    if (Date.now() > deadline) die(`轮询超时（${Math.round(maxMs / 1000)}s），轮次可能还在跑：node ask.mjs status --session ${sid}`, 3);
    await new Promise((r) => setTimeout(r, 1500));
  }
}

function printResult(fin) {
  // 终态不是 done 时，stdout 不输出正文（避免调用方把半截回答或错误文本当成功结果）。
  if (fin.status !== "done") {
    console.error(warn(`[轮次 ${fin.status}] ${fin.error || ""}`));
    if (fin.interactions?.length) printInteractions(fin.interactions);
    process.exitCode = 1;
    return;
  }
  console.log(fin.text ?? "");
}

function printInteractions(list) {
  for (const it of list) {
    if (it.answered) continue;
    console.error(warn(`\n[等待交互] ${it.kind}  request_id=${it.request_id}`));
    if (it.question) console.error(warn(`  问题: ${it.question}`));
    if (it.options?.length) for (const o of it.options) console.error(warn(`  - ${o.label}${o.description ? "  " + o.description : ""}`));
    if (it.tool) console.error(warn(`  工具: ${it.tool}`));
    console.error(dim(`  应答: node ask.mjs respond --session <sid> --request ${it.request_id} --text "你的回答"`));
  }
}

// ---------- 默认 ask ----------
if (mode === "status") await cmdStatus();
else if (mode === "respond") await cmdRespond();
else if (mode === "result") {
  const sid = takeFlag("--session");
  const maxMs = Number(takeFlag("--timeout") || TIMEOUT);
  if (!sid) die("result 需要 --session <id>");
  printResult(await pollTurn(sid, maxMs));
} else {
  const sessionId = takeFlag("--session");
  const workDir = takeFlag("--workdir");
  const stream = hasFlag("--stream");
  const prompt = argv.join(" ").trim();
  if (!prompt) {
    console.error('用法: node ask.mjs [--session <id>] [--workdir <dir>] [--stream] "任务描述"');
    console.error("      node ask.mjs status | respond --session <id> --text \"..\" | result --session <id>");
    process.exit(2);
  }

  if (sessionId) console.error(dim(`[sygj] session=${sessionId}`));
  const body = { model: "advanced", messages: [{ role: "user", content: prompt }], stream };
  if (workDir) body.work_dir = workDir;

  // 流式：滚动空闲超时——只要还在收到数据就不算超时，避免固定总时长误杀长任务。
  const streamAbort = new AbortController();
  let idleTimer = null;
  const bumpIdle = () => {
    clearTimeout(idleTimer);
    idleTimer = setTimeout(() => streamAbort.abort(new Error(`流式空闲超时（${TIMEOUT}ms 无数据）`)), TIMEOUT);
  };
  let res;
  try {
    res = await fetch(`${BASE}/v1/chat/completions`, {
      method: "POST",
      headers: { ...headers(), ...(sessionId ? { "x-sygj-session": sessionId } : {}) },
      body: JSON.stringify(body),
      signal: stream ? streamAbort.signal : AbortSignal.timeout(TIMEOUT),
    });
  } catch (e) {
    clearTimeout(idleTimer);
    die(`连不上 sygj2api（${BASE}）：${e.message}\n检查：1) 网关是否在跑  2) 生意管家是否带 --remote-debugging-port=9222 在跑`);
  }

  const sid = res.headers.get("x-sygj-session");
  if (sid) console.error(dim(`[sygj] session=${sid}`));

  if (!res.ok) {
    clearTimeout(idleTimer);
    const txt = await res.text();
    let j = null;
    try {
      j = JSON.parse(txt);
    } catch {}
    console.error(`失败 ${res.status}: ${j?.error?.message || txt.slice(0, 300)}`);
    if (j?.sygj?.interactions?.length) printInteractions(j.sygj.interactions);
    process.exit(res.status === 408 ? 3 : 1);
  }

  if (stream) {
    bumpIdle();
    const reader = res.body.getReader();
    const dec = new TextDecoder();
    let buf = "";
    // SSE 分隔符可能是 \r\n\r\n（部分代理/Windows 工具链会改写行尾），两种都要认。
    const splitBlocks = (chunk) => {
      let out = [];
      for (;;) {
        const m = /\r?\n\r?\n/.exec(chunk);
        if (!m) break;
        out.push(chunk.slice(0, m.index));
        chunk = chunk.slice(m.index + m[0].length);
      }
      return [out, chunk];
    };
    const handleBlock = (part) => {
      const line = part.trim();
      if (!line) return;
      if (line.startsWith(": sygj-status")) {
        try {
          console.error(dim(`[状态] ${JSON.parse(line.slice(13)).status}`));
        } catch {}
        return;
      }
      if (line.startsWith(": sygj-interaction")) {
        try {
          printInteractions(JSON.parse(line.slice(19)).interactions);
        } catch {}
        return;
      }
      if (!line.startsWith("data:")) return;
      const data = line.slice(5).trim();
      if (data === "[DONE]") return;
      let o;
      try {
        o = JSON.parse(data);
      } catch {
        return;
      }
      // 网关在上游失败时发 error 事件（不再把错误混进正文）：这里要显式失败退出。
      if (o.error) {
        console.error(`失败: ${o.error.message || JSON.stringify(o.error).slice(0, 300)}`);
        process.exitCode = 1;
        return;
      }
      const d = o.choices?.[0]?.delta || {};
      if (d.reasoning_content) process.stderr.write(dim(d.reasoning_content));
      if (d.content) process.stdout.write(d.content);
    };
    let streamFailed = false;
    try {
      for (;;) {
        const { done, value } = await reader.read();
        if (done) break;
        bumpIdle();
        buf += dec.decode(value, { stream: true });
        const [blocks, rest] = splitBlocks(buf);
        buf = rest;
        for (const b of blocks) handleBlock(b);
      }
      if (buf.trim()) handleBlock(buf);
    } catch (e) {
      // 客户端超时/中断：给出可读原因，而不是抛一堆栈。
      console.error(`流式读取中断: ${e?.message || e}（服务端轮次可能仍在跑，可用 result --session 取回）`);
      process.exitCode = 1;
      streamFailed = true;
    } finally {
      clearTimeout(idleTimer);
    }
    if (!streamFailed) process.stdout.write("\n");
  } else {
    const j = await res.json();
    process.stdout.write((j.choices?.[0]?.message?.content || "") + "\n");
    const s = j.sygj || {};
    if (s.thinking) console.error(dim(`[思考] ${s.thinking.slice(0, 300)}…`));
    if (s.timings) console.error(dim(`[耗时] 首个思考 ${s.timings.first_thought_ms ?? "-"}ms | 首段正文 ${s.timings.first_chunk_ms ?? "-"}ms | 总计 ${s.timings.total_ms}ms`));
    if (s.turn_id) console.error(dim(`[turn] ${s.turn_id}`));
    if (s.interactions?.length) {
      const pending = s.interactions.filter((i) => i.actionable !== false && !i.answered);
      if (pending.length) {
        printInteractions(pending);
        process.exitCode = 3;
      }
    }
  }
}
