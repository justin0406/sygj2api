// calibrate.mjs — 连 CDP（AgentHub --remote-debugging-port=9222），
// 在 renderer 里安装探针，抓取 session.prompt 的真实 params 和 agent:notification 流式事件。
// 纯 Node 22（内置 fetch / WebSocket），零依赖。
//
// 用法：
//   node tools/recon/calibrate.mjs --auto            # 自己往输入框打字并回车，触发一次真实发送
//   node tools/recon/calibrate.mjs --wait 180000     # 不自动触发，等用户在生意管家界面里手动发一条
//   node tools/recon/calibrate.mjs --dump-only       # 只导出当前探针里已抓到的内容
//
// 输出：tools/recon/capture.json（一次性侦察工具，已归档；日常无需运行）

import { writeFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { listTargets as cdpListTargets, CdpMini } from "../../lib/cdp-mini.mjs";

const SCRIPT_DIR = path.dirname(fileURLToPath(import.meta.url));

const args = process.argv.slice(2);
const opt = (name, def) => {
  const i = args.indexOf(`--${name}`);
  if (i === -1) return def;
  const v = args[i + 1];
  return v && !v.startsWith("--") ? v : true;
};
const PORT = Number(opt("port", 9222));
const AUTO = Boolean(opt("auto", false));
const DUMP_ONLY = Boolean(opt("dump-only", false));
const TEXT = String(opt("text", "你好，请简单介绍一下你自己"));
const WAIT_MS = Number(opt("wait", AUTO ? 60000 : 180000));
const OUT = String(opt("out", path.join(SCRIPT_DIR, "capture.json")));

const log = (...a) => console.log(new Date().toISOString().slice(11, 19), ...a);

// 选页链与 lib/cdp-mini.mjs 的 pickSygjPage 不同：抓包校准允许任意 sygj:// 页（含非 chat 页），
// 标题正则也更宽（AgentHub/sygj），故保留本地实现；CDP 连接/send/evaluate 已收敛到 lib/cdp-mini.mjs。
function pickPage(targets) {
  const pages = targets.filter((t) => t.type === "page" && t.webSocketDebuggerUrl);
  return (
    pages.find((t) => String(t.url).startsWith("sygj://")) ||
    pages.find((t) => /生意管家|AgentHub|sygj/i.test(String(t.title))) ||
    pages[0] ||
    null
  );
}

const PROBE_SRC = String.raw`(() => {
  if (window.__sygjRec) return "exists";
  const rec = (window.__sygjRec = { sends: [], notes: [], info: null });
  const cap = (v, n) => {
    try {
      const s = typeof v === "string" ? v : JSON.stringify(v);
      return s && s.length > n ? s.slice(0, n) + "…[truncated]" : s;
    } catch { return String(v); }
  };
  const push = (arr, item, max) => {
    arr.push(item);
    if (arr.length > max) arr.splice(0, arr.length - max);
  };
  const api = window.electronAPI && window.electronAPI.agent;
  rec.info = {
    href: location.href,
    hasApi: !!api,
    apiKeys: api ? Object.keys(api) : [],
    ua: navigator.userAgent,
    time: new Date().toISOString(),
  };
  if (!api) return "no-agent-api";
  const origSend = api.send.bind(api);
  api.send = (method, params) => {
    push(rec.sends, { t: Date.now(), method, params: cap(params, 6000) }, 300);
    try { return origSend(method, params); } catch (e) { throw e; }
  };
  const origOn = api.onNotification.bind(api);
  origOn((method, params) => {
    push(rec.notes, { t: Date.now(), method, params: cap(params, 6000) }, 600);
  });
  rec.dump = () => ({ info: rec.info, sends: rec.sends.slice(), notes: rec.notes.slice() });
  return "installed";
})()`;

async function main() {
  if (typeof WebSocket !== "function") {
    console.error("当前 Node 没有全局 WebSocket，请用 Node 22+");
    process.exit(1);
  }
  let targets;
  try {
    targets = await cdpListTargets(PORT, { timeoutMs: 5000 });
  } catch (e) {
    console.error(`连不上 CDP http://127.0.0.1:${PORT} —— 先带 --remote-debugging-port=${PORT} 重启生意管家。`);
    console.error(String(e.message || e));
    process.exit(2);
  }
  log("targets:");
  for (const t of targets) log(`  [${t.type}] ${String(t.title).slice(0, 40)} | ${String(t.url).slice(0, 100)}`);
  const page = pickPage(targets);
  if (!page) {
    console.error("没找到可用的 page target");
    process.exit(3);
  }
  log("attach:", page.id, String(page.url).slice(0, 120));
  const cdp = new CdpMini(page.webSocketDebuggerUrl, { sendTimeoutMs: 15000, onClose: () => log("CDP closed") });
  await cdp.connect();
  await cdp.send("Runtime.enable");
  log("probe:", await cdp.evaluate(PROBE_SRC));

  if (DUMP_ONLY) {
    const dump = await cdp.evaluate("JSON.stringify(window.__sygjRec ? window.__sygjRec.dump() : null)");
    writeFileSync(OUT, dump || "null");
    console.log(dump);
    process.exit(0);
  }

  if (AUTO) {
    const focused = await cdp.evaluate(String.raw`(() => {
      const cands = [
        "textarea:not([disabled])",
        '[contenteditable="true"]',
        '[role="textbox"]',
        "div.composer textarea",
        ".ProseMirror",
      ];
      for (const sel of cands) {
        const el = document.querySelector(sel);
        if (el) {
          el.focus();
          const r = el.getBoundingClientRect();
          return { sel, tag: el.tagName, x: Math.round(r.x + r.width / 2), y: Math.round(r.y + r.height / 2), visible: r.width > 0 && r.height > 0 };
        }
      }
      return null;
    })()`);
    log("focus input:", JSON.stringify(focused));
    if (!focused) {
      log("没找到输入框，改为等用户手动发消息");
    } else {
      await cdp.send("Input.insertText", { text: TEXT });
      await new Promise((r) => setTimeout(r, 400));
      for (const type of ["keyDown", "keyUp"]) {
        await cdp.send("Input.dispatchKeyEvent", {
          type,
          key: "Enter",
          code: "Enter",
          text: type === "keyDown" ? "\r" : undefined,
          windowsVirtualKeyCode: 13,
          nativeVirtualKeyCode: 13,
        });
      }
      log("已输入并回车:", TEXT);
    }
  } else {
    log(`等你在生意管家窗口里发一条消息（最多 ${Math.round(WAIT_MS / 1000)}s）…`);
  }

  const started = Date.now();
  let sawPrompt = false;
  let promptAt = 0;
  let lastSnapshot = "";
  let noteCount = 0;
  let sendCount = 0;

  while (Date.now() - started < WAIT_MS + 45000) {
    await new Promise((r) => setTimeout(r, 500));
    let snap;
    try {
      snap = await cdp.evaluate("JSON.stringify(window.__sygjRec ? window.__sygjRec.dump() : null)");
    } catch (e) {
      log("evaluate 失败:", String(e.message || e));
      break;
    }
    if (!snap || snap === "null") continue;
    if (snap !== lastSnapshot) lastSnapshot = snap;
    const dump = JSON.parse(snap);
    const promptSends = dump.sends.filter((s) => /^session\.prompt$|prompt$/i.test(String(s.method)));
    if (dump.sends.length !== sendCount || dump.notes.length !== noteCount) {
      sendCount = dump.sends.length;
      noteCount = dump.notes.length;
      log(`sends=${sendCount} notes=${noteCount} lastSend=${dump.sends.at(-1)?.method || "-"} lastNote=${dump.notes.at(-1)?.method || "-"}`);
    }
    if (!sawPrompt && promptSends.length) {
      sawPrompt = true;
      promptAt = Date.now();
      log("★ 抓到 session.prompt：", JSON.stringify(promptSends.at(-1)).slice(0, 1500));
    }
    if (sawPrompt && Date.now() - promptAt > 30000) break;
    if (!sawPrompt && Date.now() - started > WAIT_MS) {
      log("等待超时，导出已抓到的内容");
      break;
    }
    if (sawPrompt && dump.notes.length) {
      const done = dump.notes.some((n) => /complete|finish|done|end|idle|stopped/i.test(String(n.method)));
      if (done) log("检测到结束事件:", dump.notes.at(-1)?.method);
    }
  }

  const finalRaw = await cdp.evaluate("JSON.stringify(window.__sygjRec ? window.__sygjRec.dump() : null)");
  const dump = finalRaw ? JSON.parse(finalRaw) : null;
  writeFileSync(OUT, JSON.stringify(dump, null, 2), "utf8");
  log("== 抓包汇总 ==");
  if (dump) {
    log("sends:", JSON.stringify(dump.sends.map((s) => s.method)));
    const byMethod = {};
    for (const n of dump.notes) byMethod[n.method] = (byMethod[n.method] || 0) + 1;
    log("notes by method:", JSON.stringify(byMethod, null, 2));
    const sp = dump.sends.find((s) => /prompt/i.test(String(s.method)));
    if (sp) console.log("\n=== session.prompt 原始调用 ===\n" + JSON.stringify(sp, null, 2));
    console.log("\n=== 前 3 条 notification ===\n" + JSON.stringify(dump.notes.slice(0, 3), null, 2));
  }
  log("已写入", OUT);
  process.exit(0);
}

main().catch((e) => {
  console.error("FATAL:", e?.stack || e);
  process.exit(1);
});
