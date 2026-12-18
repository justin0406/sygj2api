// tools/cdp.mjs — 调试工具：eval（在生意管家页面执行 JS 并打印结果）/ shot（截窗口 PNG）。
// 阶段4由根目录 cdp_eval.mjs + screenshot.mjs 合并而来；两个旧文件保留为薄转发，旧命令契约不变。
//
// 用法：
//   node tools/cdp.mjs eval "表达式"
//   node tools/cdp.mjs eval --file expr.js
//   node tools/cdp.mjs eval --json "[...]"     # 兼容旧 flag：输出本就按结果类型自动 JSON 化
//   node tools/cdp.mjs eval --url chat "1+1"   # 按 URL 子串选 target（flag 可出现在任意位置）
//   node tools/cdp.mjs shot <out.png> [url包含片段]
//
// CDP 端口默认 9222，可用 SYGJ_CDP_PORT 覆盖（与 server.mjs 口径一致）。纯 Node 22，零依赖。
import { readFileSync, writeFileSync } from "node:fs";
import { pathToFileURL } from "node:url";
import { listTargets, pickSygjPage, CdpMini } from "../lib/cdp-mini.mjs";

const PORT = Number(process.env.SYGJ_CDP_PORT || 9222);

async function connectPage(pickOpts) {
  const list = await listTargets(PORT);
  const page = pickSygjPage(list, pickOpts);
  if (!page) {
    console.error("no page target");
    process.exit(3);
  }
  const cdp = new CdpMini(page.webSocketDebuggerUrl);
  await cdp.connect();
  return { cdp, page };
}

export async function runEval(args) {
  // 先剥 flag 再拼表达式：旧实现先 args.join(" ") 再删 flag，--url/--json 及其取值
  // 会混进待执行 JS（阶段2已修，此处保持修复，不许回退）。
  let urlMatch = "";
  let filePath = "";
  const rest = [];
  for (let i = 0; i < args.length; i++) {
    const a = args[i];
    if (a === "--url" || a === "--file") {
      const v = args[i + 1];
      if (v === undefined || v === "") {
        console.error(`missing value for ${a}`);
        process.exit(2);
      }
      if (a === "--url") urlMatch = v;
      else filePath = v;
      i++;
    } else if (a === "--json") {
      // 兼容旧用法：输出本就按结果类型自动 JSON 化，此 flag 只需剥掉、不进表达式。
    } else {
      rest.push(a);
    }
  }
  const expr = filePath ? readFileSync(filePath, "utf8") : rest.join(" ");
  if (!expr) {
    console.error('usage: node cdp_eval.mjs "<js>" | --file expr.js [--url <substr>] [--json]');
    process.exit(2);
  }

  const { cdp } = await connectPage({ urlMatch, preferNotLogin: true });
  await cdp.send("Runtime.enable");
  let v;
  try {
    v = await cdp.evaluate(expr);
  } catch (e) {
    if (e.exceptionDetails) {
      console.error("PAGE EXCEPTION:", e.exceptionDetails.text);
      console.error(JSON.stringify(e.exceptionDetails.exception?.description || "").slice(0, 2000));
      process.exit(4);
    }
    throw e;
  }
  if (typeof v === "string") console.log(v);
  else console.log(JSON.stringify(v, null, 2));
  process.exit(0);
}

export async function runShot(args) {
  const outFile = args[0] || "shot.png";
  const urlMatch = args[1] || "";
  const { cdp, page } = await connectPage({ urlMatch, matchTitle: false });
  await cdp.send("Page.enable");
  const r = await cdp.send("Page.captureScreenshot", { format: "png" });
  writeFileSync(outFile, Buffer.from(r.data, "base64"));
  console.log(`saved ${outFile} <- ${page.title} | ${page.url}`);
  process.exit(0);
}

// 直接运行时做子命令分发；被根目录薄转发 import 时不自动执行。
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const [sub, ...rest] = process.argv.slice(2);
  if (sub === "eval") await runEval(rest);
  else if (sub === "shot") await runShot(rest);
  else {
    console.error('usage: node tools/cdp.mjs eval "<js>" | shot <out.png> [url-substr]');
    process.exit(2);
  }
}
