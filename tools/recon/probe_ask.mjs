// probe_ask.mjs — 诊断：抓 ask_user_question 触发时上游真实的通知 method 名。
//
// 背景：真实交互轮次里网关只收到 update.toolCall(ask_user_question) 之后静默超时，
// 从没收到可应答的 interaction。怀疑上游发问题的 method 名 ≠ 我们 WANTED 白名单里
// 假设的 "update.userQuestion"。本脚本并联装一个「全量、不过滤」
// 的 onNotification tap（ipcRenderer.on 是追加监听，不会顶掉网关的桥），触发一次真实
// 提问轮次，把页面侧收到的每个 method 原样打印出来。
//
// 用法：node tools/recon/probe_ask.mjs [--base http://127.0.0.1:8787] [--wait 120]（一次性诊断，已归档）
// 跑完自动卸载 tap。消耗一次真实模型额度。
import { listTargets, pickSygjPage, CdpMini } from "../../lib/cdp-mini.mjs";

const PORT = Number(process.env.SYGJ_CDP_PORT || 9222);
const argv = process.argv.slice(2);
const opt = (n, d) => { const i = argv.indexOf(n); return i >= 0 && argv[i + 1] ? argv[i + 1] : d; };
const BASE = String(opt("--base", process.env.SYGJ_BASE || "http://127.0.0.1:8787")).replace(/\/+$/, "");
const TOKEN = process.env.SYGJ_API_TOKEN || "";
const WAIT_S = Number(opt("--wait", "120"));

// ---- 连 CDP，定位生意管家 chat 页（连接/选页/evaluate 共享 lib/cdp-mini.mjs）----
const list = await listTargets(PORT);
const page = pickSygjPage(list);
if (!page) { console.error("no page target"); process.exit(3); }
console.log("页面:", page.title, page.url);

const cdp = new CdpMini(page.webSocketDebuggerUrl);
await cdp.connect();
const evalIn = (expr) => cdp.evaluate(expr);
await cdp.send("Runtime.enable");

// ---- 装全量 tap（幂等）----
const install = await evalIn(`(() => {
  if (!window.electronAPI?.agent?.onNotification) return "no-api";
  if (!window.__probe) {
    window.__probe = [];
    window.__probeOff = window.electronAPI.agent.onNotification((m, p) => {
      try { window.__probe.push({ m: String(m), p: typeof p === "string" ? p : JSON.stringify(p), t: Date.now() }); if (window.__probe.length > 8000) window.__probe.shift(); } catch (e) {}
    });
  }
  return "installed";
})()`);
console.log("tap:", install);
if (install === "no-api") { console.error("electronAPI.agent 不可用（可能停在登录页）"); process.exit(4); }
await evalIn(`window.__probe.length = 0`); // 清空历史

// ---- 通过网关触发一次 ask_user_question 轮次（流式，边读边看网关侧注释行）----
const ac = new AbortController();
const stopAll = () => { try { ac.abort(); } catch {} };
process.on("SIGINT", () => { stopAll(); });

console.log(`\n触发提问轮次（最多观察 ${WAIT_S}s）…`);
const headers = { "content-type": "application/json" };
if (TOKEN) headers.authorization = "Bearer " + TOKEN;
let sid = "";
const streamTask = (async () => {
  try {
    const res = await fetch(BASE + "/v1/chat/completions", {
      method: "POST", headers, signal: ac.signal,
      body: JSON.stringify({
        model: "advanced", stream: true,
        messages: [{ role: "user", content: "请务必调用 ask_user_question 工具向我提一个问题，问「测试选哪个？」，给「甲」「乙」两个选项。在拿到我的选择之前不要给最终答案。" }],
      }),
    });
    sid = res.headers.get("x-sygj-session") || "";
    console.log("网关 session:", sid, "status:", res.status);
    const reader = res.body.getReader();
    const dec = new TextDecoder();
    let buf = "";
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      buf += dec.decode(value, { stream: true });
      let idx;
      while ((idx = buf.indexOf("\n\n")) >= 0) {
        const block = buf.slice(0, idx).trim(); buf = buf.slice(idx + 2);
        if (block.startsWith(": ")) console.log("  [网关注释]", block.slice(0, 200));
      }
    }
    console.log("  [网关流结束]");
  } catch (e) {
    if (e?.name !== "AbortError") console.log("  [网关流异常]", e?.message);
  }
})();

// ---- 轮询页面侧 __probe，打印每个新 method ----
const seenMethods = new Map(); // method -> count
const t0 = Date.now();
let questionHit = null;
let lastLen = 0;
while ((Date.now() - t0) < WAIT_S * 1000) {
  await new Promise((r) => setTimeout(r, 2500));
  const snap = await evalIn(`JSON.stringify(window.__probe.slice(${lastLen}))`).catch(() => "[]");
  let arr = []; try { arr = JSON.parse(snap); } catch {}
  lastLen += arr.length;
  for (const e of arr) {
    seenMethods.set(e.m, (seenMethods.get(e.m) || 0) + 1);
    const isQuestionish = /question|ask|interact|permission|approval|select/i.test(e.m) ||
      /"options"|"questions"|requestId/.test(e.p || "");
    const mark = isQuestionish ? "  <<< 疑似交互" : "";
    console.log(`  [page +${((e.t - t0) / 1000).toFixed(1)}s] ${e.m}${mark}`);
    if (isQuestionish) {
      console.log("        params:", String(e.p).slice(0, 600));
      if (!questionHit && /question|ask|interact|select/i.test(e.m)) questionHit = { m: e.m, p: e.p };
    }
  }
  if (questionHit) { console.log("\n命中疑似提问通知，停止观察。"); stopAll(); break; }
}

// ---- 卸载 tap + 汇总 ----
await evalIn(`(() => { try { window.__probeOff && window.__probeOff(); } catch(e){} delete window.__probe; delete window.__probeOff; return "removed"; })()`).catch(() => {});
console.log("\n=== 本轮页面侧收到的全部 method（计数）===");
for (const [m, c] of [...seenMethods.entries()].sort()) console.log(`  ${c}\t${m}`);
console.log("\n结论提示：若上面出现带 questions/options 的 method 但名字不是 update.userQuestion，");
console.log("        就是 server.mjs 的 WANTED 白名单/正则漏了它 —— 据此修正即可。");
cdp.close();
process.exit(0);
