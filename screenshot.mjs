// screenshot.mjs — 薄转发到 tools/cdp.mjs shot（阶段4合并实现；旧命令契约不变）。
// 用法：
//   node screenshot.mjs <out.png> [url包含片段]
// 纯 Node 22，零依赖。CDP 端口默认 9222，可用 SYGJ_CDP_PORT 覆盖。
import { runShot } from "./tools/cdp.mjs";
await runShot(process.argv.slice(2));
