// 在 renderer 打包产物里定位 config.update 的调用点与参数形状（替代会被 shell 卡死的大目录 grep）。
// 一次性侦察工具，已归档；结论已进 README「限制」。
// 运行：node tools/recon/find-config-update.mjs [--assets <解包目录>]
//   → 写出 tools/recon/out/config_update_hits.txt；解包目录也可用 SYGJ_RECON_ASSETS 指定。
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const SCRIPT_DIR = path.dirname(fileURLToPath(import.meta.url));
const args = process.argv.slice(2);
const argVal = (name) => {
  const i = args.indexOf(name);
  return i >= 0 && args[i + 1] && !args[i + 1].startsWith("--") ? args[i + 1] : "";
};
// 默认相对仓库根找同级 sygj-recon，不再写死 D:\DSH 旧路径。
const ASSETS =
  argVal("--assets") ||
  process.env.SYGJ_RECON_ASSETS ||
  path.join(SCRIPT_DIR, "..", "..", "..", "sygj-recon", "ext", "out", "renderer", "assets");
const OUT = path.join(SCRIPT_DIR, "out", "config_update_hits.txt");
const PATTERNS = ["config.update", "selectedModel", "modelSettings", "setModel", "modelList", "providers.platform"];
const WINDOW_BEFORE = 600;
const WINDOW_AFTER = 1200;
const MAX_HITS_PER_PATTERN = 5;

if (!fs.existsSync(ASSETS)) {
  console.error(`assets 目录不存在: ${ASSETS}（用 --assets 或 SYGJ_RECON_ASSETS 指定解包目录）`);
  process.exit(1);
}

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

fs.mkdirSync(path.dirname(OUT), { recursive: true });
fs.writeFileSync(OUT, chunks.join("\n"), "utf8");
console.log(JSON.stringify({ scanned: fileCount, hits: chunks.length, out: OUT }));
