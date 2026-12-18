// cdp_eval.mjs — 薄转发到 tools/cdp.mjs eval（阶段4合并实现；旧命令与退出码契约不变）。
// 用法：
//   node cdp_eval.mjs "表达式"
//   node cdp_eval.mjs --file expr.js
//   node cdp_eval.mjs --json "[...]"     # 兼容旧 flag：输出按结果类型自动 JSON 化
//   node cdp_eval.mjs --url chat "1+1"   # 按 URL 子串选 target（flag 可出现在任意位置）
// 纯 Node 22，零依赖。CDP 端口默认 9222，可用 SYGJ_CDP_PORT 覆盖。
import { runEval } from "./tools/cdp.mjs";
await runEval(process.argv.slice(2));
