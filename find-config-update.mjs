// 在 renderer 打包产物里定位 config.update 的调用点与参数形状（替代会被 shell 卡死的大目录 grep）。
// 运行：node find-config-update.mjs   → 写出 config_update_hits.txt（项目根）
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const SCRIPT_DIR = path.dirname(fileURLToPath(import.meta.url));
const ASSETS = "D:\\DSH\\sygj-recon\\ext\\out\\renderer\\assets";
const OUT = path.join(SCRIPT_DIR, "config_update_hits.txt");
const PATTERNS = ["config.update", "selectedModel", "modelSettings", "setModel", "modelList", "providers.platform"];
const WINDOW_BEFORE = 600;
const WINDOW_AFTER = 1200;
const MAX_HITS_PER_PATTERN = 5;

const chunks = [];
let fileCount = 0;
for (const name of fs.readdirSync(ASSETS)) {
  if (!name.endsWith(".js")) continue;
  const p = path.join(ASSETS, name);
  let st;
  try {
    st = fs.statSync(p);
  } catch {
    continue;
  }
  if (st.size > 60 * 1024 * 1024) continue;
  let src;
  try {
    src = fs.readFileSync(p, "utf8");
  } catch {
    continue;
  }
  fileCount++;
  for (const pat of PATTERNS) {
    let i = -1;
    let n = 0;
    while ((i = src.indexOf(pat, i + 1)) !== -1 && n < MAX_HITS_PER_PATTERN) {
      n++;
      const start = Math.max(0, i - WINDOW_BEFORE);
      chunks.push(`===== ${name} ##### ${pat} @${i}\n${src.slice(start, i + WINDOW_AFTER)}\n`);
    }
  }
}

fs.writeFileSync(OUT, chunks.join("\n"), "utf8");
console.log(JSON.stringify({ scanned: fileCount, hits: chunks.length, out: OUT }));
