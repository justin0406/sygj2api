// live-liveness.mjs — 实测：长工具执行期间，上游还有哪些事件在撑「活性」。
//
// 背景：滚动静默超时依赖「收到任何事件就重置」。若长工具执行期上游只剩 update.traceSpan，
// 而桥又没订阅它，轮次就会被误判为挂死。server.mjs 已把这些事件按 liveness 处理，但从未实测。
//
// 做法：在页面装一个「全量不过滤」tap，发一个会执行 ~25s bash 工具的任务，
// 分析 toolCall → toolCallResult 之间每个 method 的到达时刻与间隔。
//
// 用法：node test/live-liveness.mjs [--sleep 25]
// 注意：需要 AgentHub 带 CDP；会创建真实会话并消耗额度；会真实执行 sleep 命令。
import { spawn } from "node:child_process";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { freePort, waitPort, sleep } from "./_helpers.mjs";
import { listTargets, pickSygjPage, CdpMini } from "../lib/cdp-mini.mjs";

const HERE = path.dirname(fileURLToPath(import.meta.url));
const ROOT = path.resolve(HERE, "..");
const argv = process.argv.slice(2);
const opt = (n, d) => {
  const i = argv.indexOf(n);
  return i >= 0 && argv[i + 1] ? argv[i + 1] : d;
};
const CDP_PORT = Number(opt("--cdp", "9222"));
const SLEEP_S = Number(opt("--sleep", "25"));
// 用于验证修复：把常规静默超时压低（远小于工具执行时长），工具超时保持默认。
// 若修复生效，长工具轮次应能跑完；若未生效，会在 TIMEOUT_MS 处被 504 取消。
const SHORT_TIMEOUT_MS = Number(opt("--short-timeout", "5000"));
const info = (k, v) => console.log("····  " + k + ": " + v);

// ---------------- 连 CDP，装全量 tap（连接/选页/evaluate 共享 lib/cdp-mini.mjs）----------------
// 旧选页链无「标题含生意管家」一级，matchTitle:false 保持原语义。
const list = await listTargets(CDP_PORT);
const page = pickSygjPage(list, { matchTitle: false });
if (!page) {
  console.error("没有可用的生意管家页面 target");
  process.exit(3);
}
info("页面", `${page.title} ${page.url}`);

const cdp = new CdpMini(page.webSocketDebuggerUrl);
await cdp.connect();
const evalIn = (expr) => cdp.evaluate(expr);
await cdp.send("Runtime.enable");

const installed = await evalIn(`(() => {
  if (!window.electronAPI?.agent?.onNotification) return "no-api";
  if (!window.__lvTap) {
    window.__lvTap = [];
    window.__lvTapOff = window.electronAPI.agent.onNotification((m, p) => {
      try {
        const s = typeof p === "string" ? p : JSON.stringify(p);
        const sid = (() => { try { return JSON.parse(s).sessionId || ""; } catch { return ""; } })();
        const tool = (() => { try { const o = JSON.parse(s); return (o.toolCall && o.toolCall.name) || o.toolName || ""; } catch { return ""; } })();
        const st = (() => { try { const o = JSON.parse(s); return (o.toolCall && o.toolCall.status) || ""; } catch { return ""; } })();
        window.__lvTap.push({ m: String(m), t: Date.now(), sid, tool, st, len: s.length });
        if (window.__lvTap.length > 20000) window.__lvTap.shift();
      } catch (e) {}
    });
  }
  return "installed";
})()`);
info("tap", installed);
if (installed === "no-api") {
  console.error("electronAPI.agent 不可用（可能停在登录页）");
  cdp.close();
  process.exit(4);
}
await evalIn(`window.__lvTap.length = 0`);

// ---------------- 起一个独立网关实例（auto-approve + 项目 workdir） ----------------
const PORT = await freePort();
const inst = spawn(process.execPath, [path.join(ROOT, "server.mjs"), "--port", String(PORT)], {
  cwd: ROOT,
  stdio: ["ignore", "pipe", "pipe"],
  env: {
    ...process.env,
    SYGJ_AUTO_APPROVE: "1", // 工具权限自动通过，避免卡在交互
    SYGJ_WORKDIR: ROOT, // workdir 内执行，减少出目录权限
    // 关键：常规静默超时压到 5s（工具执行必然超过它），工具超时保持默认 900s。
    // 若工具窗口修复生效，长工具轮次必须能跑完而不是 504。
    SYGJ_TIMEOUT_MS: String(SHORT_TIMEOUT_MS),
    SYGJ_TOOL_TIMEOUT_MS: "900000",
  },
});
let instLog = "";
inst.stdout.on("data", (d) => (instLog += d));
inst.stderr.on("data", (d) => (instLog += d));
const BASE = `http://127.0.0.1:${PORT}`;

let exitCode = 0;
try {
  if (!(await waitPort(BASE + "/health"))) throw new Error("实例未启动：\n" + instLog);
  info("实例", BASE + `（auto-approve, workdir=项目目录, 静默超时=${SHORT_TIMEOUT_MS}ms, 工具超时=900s）`);

  const prompt =
    `请在 bash 中执行这一条命令并等待它结束：sleep ${SLEEP_S}; echo DONE_${SLEEP_S}。` +
    `只做这一件事，不要调用其他工具，不要提前结束。执行完后用一句话回复命令输出。`;
  info("任务", prompt.slice(0, 90) + "…");

  const t0 = Date.now();
  const reqP = fetch(BASE + "/v1/chat/completions", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ model: "advanced", messages: [{ role: "user", content: prompt }] }),
    signal: AbortSignal.timeout(180000),
  }).then(async (r) => ({ status: r.status, body: await r.json().catch(() => ({})) }));

  // 边等边轮询 tap，记录到达过程
  let snapIdx = 0;
  const timeline = [];
  const deadline = Date.now() + 170000;
  let done = false;
  let result = null;
  reqP.then((r) => {
    done = true;
    result = r;
  });
  while (Date.now() < deadline) {
    await sleep(1000);
    const raw = await evalIn(`JSON.stringify(window.__lvTap.slice(${snapIdx}))`).catch(() => "[]");
    let arr = [];
    try {
      arr = JSON.parse(raw);
    } catch {}
    snapIdx += arr.length;
    for (const e of arr) timeline.push(e);
    if (done) break;
  }
  if (!result) result = await reqP.catch((e) => ({ status: 0, body: { error: { message: String(e?.message || e) } } }));
  const totalMs = Date.now() - t0;
  info("HTTP", `${result.status} 用时 ${totalMs}ms`);
  info("回答", JSON.stringify(String(result.body?.choices?.[0]?.message?.content || "").slice(0, 120)));

  // ---------------- 分析 ----------------
  const byMethod = new Map();
  for (const e of timeline) byMethod.set(e.m, (byMethod.get(e.m) || 0) + 1);
  console.log("\n=== 本轮页面侧收到的全部 method（计数）===");
  for (const [m, c] of [...byMethod.entries()].sort((a, b) => b[1] - a[1])) console.log(`  ${String(c).padStart(4)}  ${m}`);

  // 找工具执行窗口：第一个 toolCall 的 running 到 toolCallResult
  const toolStart = timeline.find((e) => e.m === "update.toolCall" && /running/i.test(e.st || ""));
  const toolEnd = timeline.find((e) => e.m === "update.toolCallResult" || (e.m === "update.toolCall" && /success|completed|done/i.test(e.st || "")));
  if (toolStart && toolEnd) {
    const win = timeline.filter((e) => e.t >= toolStart.t && e.t <= toolEnd.t);
    info("工具", `${toolStart.tool || "?"} 窗口 ${toolEnd.t - toolStart.t}ms，窗口内事件 ${win.length} 条`);
    const winBy = new Map();
    for (const e of win) winBy.set(e.m, (winBy.get(e.m) || 0) + 1);
    console.log("  窗口内 method 分布：");
    for (const [m, c] of [...winBy.entries()].sort((a, b) => b[1] - a[1])) console.log(`    ${String(c).padStart(4)}  ${m}`);
    // 最大间隔：活性判定的关键
    let maxGap = 0;
    let maxGapAt = null;
    let prev = toolStart.t;
    for (const e of win) {
      const gap = e.t - prev;
      if (gap > maxGap) {
        maxGap = gap;
        maxGapAt = e;
      }
      prev = e.t;
    }
    const tailGap = toolEnd.t - prev;
    if (tailGap > maxGap) {
      maxGap = tailGap;
      maxGapAt = null;
    }
    info("窗口内最大事件间隔", `${maxGap}ms${maxGapAt ? "（后接 " + maxGapAt.m + ")" : "（到尾）"}`);
    // 关键：窗口内事件的精确时刻（相对窗口开始），用来判断 dry-span 到底在何时发出。
    console.log("  窗口内事件时刻（相对工具开始）：");
    for (const e of win) console.log(`    +${String(e.t - toolStart.t).padStart(6)}ms  ${e.m}${e.tool ? " " + e.tool : ""}${e.st ? " " + e.st : ""}`);
    console.log(
      maxGap < 30000
        ? "\n结论：工具执行期事件间隔 < 30s，默认滚动静默超时（300s）不会误杀。"
        : "\n结论：工具执行期存在 > 30s 空档，需要依赖 liveness 事件兜底。"
    );
    // 明确回答：这段时间是否只有 traceSpan 撑活性
    const inWindowNonLiveness = win.filter(
      (e) => !["update.traceSpan", "update.performanceMetric", "update.performanceReceipt"].includes(e.m)
    );
    const spanTimes = win.filter((e) => e.m === "update.traceSpan").map((e) => e.t - toolStart.t);
    if (spanTimes.length) info("traceSpan 时刻", JSON.stringify(spanTimes));
    info("窗口内非活性事件", String(inWindowNonLiveness.length) + "（" + inWindowNonLiveness.map((e) => e.m).join(", ") + "）");
    // 工具执行期间的“纯静默”时长：相邻两个事件之间的最大间隔就是它
    info(
      "判定",
      maxGap > 30000
        ? "长工具会撞静默超时，必须依赖 liveness 事件（已实现）"
        : "长工具期间事件间隔远小于 300s，默认超时安全"
    );
  } else {
    console.log("\n未捕获到工具执行窗口（可能模型没用 bash）。本轮 method 时间线：");
    for (const e of timeline.slice(0, 40)) console.log(`  +${((e.t - t0) / 1000).toFixed(1)}s ${e.m} ${e.tool || ""} ${e.st || ""}`);
    exitCode = 1;
  }

  // 再核对：窗口内是否只有 traceSpan 这类“活性事件”
  const livenessish = new Set(["update.traceSpan", "update.performanceMetric", "update.performanceReceipt"]);
  if (toolStart && toolEnd) {
    const win = timeline.filter((e) => e.t >= toolStart.t && e.t <= toolEnd.t && !livenessish.has(e.m));
    info("窗口内非活性事件数", String(win.length));
    if (win.length === 0) console.log("  注意：工具执行期只剩 liveness 事件 —— 桥必须订阅它们，否则会被误判挂死。");
  }
} catch (e) {
  console.log("FAIL " + (e?.stack || e));
  exitCode = 1;
} finally {
  await evalIn(`(() => { try { window.__lvTapOff && window.__lvTapOff(); } catch(e){} delete window.__lvTap; delete window.__lvTapOff; return "removed"; })()`).catch(() => {});
  try { inst.kill(); } catch {}
  cdp.close();
  await sleep(300);
}
process.exit(exitCode);
