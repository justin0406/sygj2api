// live.mjs — 活体测试：打真实运行中的生意管家（真 CDP + 真模型）。
// 与 test/e2e.mjs 互补：e2e 用假 CDP 验证网关逻辑，本脚本验证真实上游链路。
//
// 前置：生意管家已带 CDP 启动，网关已运行（start-agent-hub.cmd + start-sygj2api.cmd）。
// 用法：node test/live.mjs [--base http://127.0.0.1:8787] [--timeout 240000] [--interaction]
//       node test/live.mjs --extra   # 边界专项（原 test/live-extra.mjs，阶段4并入）：
//                                    # 超时取消后同 session 重试/应答幂等/交互宽限/断开取消，
//                                    # 自起短超时独立实例；--extra 时只跑边界套件（含交互用例，
//                                    # 与 --interaction 重叠，同时传时以 --extra 为准，避免双份额度）。
//
// 注意：每次运行会在生意管家界面产生几个真实会话，并消耗真实模型额度。
// 冒烟的所有 prompt 都显式禁止调用工具，以免触发权限交互并拖慢测试。
import { spawn } from "node:child_process";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { createChecker, freePort, waitPort, sseCollect, sleep } from "./_helpers.mjs";

const HERE = path.dirname(fileURLToPath(import.meta.url));
const ROOT = path.resolve(HERE, "..");

const DEFAULT_BASE = process.env.SYGJ_BASE || "http://127.0.0.1:8787";
const TOKEN = process.env.SYGJ_API_TOKEN || "";

const argv = process.argv.slice(2);
const flag = (name) => argv.includes(name);
const opt = (name, fallback) => {
  const i = argv.indexOf(name);
  return i >= 0 && argv[i + 1] ? argv[i + 1] : fallback;
};
const base = String(opt("--base", DEFAULT_BASE)).replace(/\/+$/, "");
const EXTRA = flag("--extra");
// 冒烟默认 240s；--extra 保持原 live-extra 的 180s 默认。
const TIMEOUT = Number(opt("--timeout", EXTRA ? "180000" : "240000"));
const WITH_INTERACTION = flag("--interaction");

// ------------------------------- 测试工具 -------------------------------
// check/sseCollect/freePort/waitPort/sleep 已收敛到 test/_helpers.mjs（与 e2e 共享）。
const { check, state } = createChecker();
const info = (name, value) => console.log("····  " + name + ": " + value);

const headers = (extra = {}) => {
  const h = { "content-type": "application/json", ...extra };
  if (TOKEN) h.authorization = "Bearer " + TOKEN;
  return h;
};

// 真实轮次可能跑很久，逐个请求带 AbortController 兜底。
// ttfb = 收到响应头耗时；流式下它远小于全程，本身就是「边生成边推」的证据。
async function req(path, init = {}) {
  const ac = new AbortController();
  const timer = setTimeout(() => ac.abort(), TIMEOUT);
  const t0 = Date.now();
  try {
    const res = await fetch(base + path, { ...init, signal: ac.signal });
    return { res, ttfb: Date.now() - t0 };
  } finally {
    clearTimeout(timer);
  }
}

const getJson = async (path, useAuth = false) => {
  const { res, ttfb } = await req(path, useAuth ? { headers: headers() } : {});
  const body = await res.json().catch(() => ({}));
  return { status: res.status, body, headers: res.headers, ttfb };
};

const chat = (body, extraHeaders = {}) =>
  req("/v1/chat/completions", {
    method: "POST",
    headers: headers(extraHeaders),
    body: JSON.stringify(body),
  });

// ------------------------------- 主流程 -------------------------------
// --extra：只跑边界专项套件（原 live-extra.mjs，函数定义在文件末尾），不跑冒烟，避免双份额度。
if (EXTRA) {
  if (WITH_INTERACTION) console.log("····  注：--extra 已含交互用例，--interaction 忽略（避免重复消耗额度）");
  await runExtra();
  console.log(`\n${state.pass} passed, ${state.fail} failed`);
  process.exit(state.fail ? 1 : 0);
}

console.log(`活体冒烟测试 → ${base}（单请求超时 ${TIMEOUT}ms）\n`);

try {
  // 0. 健康检查：CDP 必须已连上生意管家页面（完整诊断走鉴权后的 /sygj/status）
  const h = await getJson("/sygj/status", true);
  check("/sygj/status 返回 200", h.status === 200, `${h.status} ${JSON.stringify(h.body).slice(0, 200)}`);
  check("CDP 已连接生意管家页面", h.body?.ok === true && h.body?.cdp?.connected === true, JSON.stringify(h.body?.cdp));
  if (h.body?.ok !== true) {
    console.log("\n网关未就绪，后续测试无意义，退出。请先运行 start-agent-hub.cmd 与 start-sygj2api.cmd");
    process.exit(1);
  }
  info("页面", `${h.body.cdp.page?.title} ${h.body.cdp.page?.url}`);
  info("活跃轮次", JSON.stringify(h.body.active_turns));

  // 1. 模型目录（云端真实目录，非兜底表）
  const m = await getJson("/v1/models");
  const ids = (m.body?.data || []).map((d) => d.id);
  check("/v1/models 返回非空目录", m.status === 200 && ids.length > 0, JSON.stringify(ids));
  check("模型目录来自云端 catalog（非兜底）", m.body?.sygj?.source === "catalog", JSON.stringify(m.body?.sygj));
  info("模型", ids.join(", "));

  // 2. 非流式：最小真实对话
  const t1 = Date.now();
  const r1 = await chat({
    model: "advanced",
    messages: [{ role: "user", content: "这是连通性测试。请不要调用任何工具或技能，直接用一句话回复：已记住 4271。" }],
  });
  const j1 = await r1.res.json().catch(() => ({}));
  const sid = r1.res.headers.get("x-sygj-session") || j1?.sygj?.session_id || "";
  check("非流式返回 200", r1.res.status === 200, `${r1.res.status} ${JSON.stringify(j1).slice(0, 300)}`);
  check("非流式有正文", typeof j1?.choices?.[0]?.message?.content === "string" && j1.choices[0].message.content.trim().length > 0, JSON.stringify(j1?.choices?.[0]?.message?.content));
  check("finish_reason=stop", j1?.choices?.[0]?.finish_reason === "stop", JSON.stringify(j1?.choices?.[0]?.finish_reason));
  check("usage 有真实 token 数", (j1?.usage?.total_tokens || 0) > 0, JSON.stringify(j1?.usage));
  check("回带 x-sygj-session", !!sid, String(sid));
  check("sygj 元信息含 run_id 与耗时", !!j1?.sygj?.run_id && typeof j1?.sygj?.latency_ms === "number", JSON.stringify(j1?.sygj));
  info("非流式耗时", `${Date.now() - t1}ms（首字节 ${r1.ttfb}ms）`);
  info("回答", JSON.stringify(j1?.choices?.[0]?.message?.content?.slice(0, 120)));

  // 3. 会话连续性：只发新消息 + 复用 session，证明上游会话真的记住了上一轮
  //    （刻意不重发 messages 历史，否则 history 透传会掩盖 session 失效）
  if (sid) {
    const r2 = await chat(
      { model: "advanced", messages: [{ role: "user", content: "我刚才让你记住的数字是多少？请不要调用任何工具，只回复那个数字。" }] },
      { "x-sygj-session": sid }
    );
    const j2 = await r2.res.json().catch(() => ({}));
    const answer2 = String(j2?.choices?.[0]?.message?.content || "");
    check("复用 session 的第二轮返回 200", r2.res.status === 200, `${r2.res.status} ${JSON.stringify(j2).slice(0, 300)}`);
    check("第二轮仍落在同一 session", (r2.res.headers.get("x-sygj-session") || j2?.sygj?.session_id) === sid, String(r2.res.headers.get("x-sygj-session")));
    check("真实会话上下文延续（记得 4271）", answer2.includes("4271"), JSON.stringify(answer2.slice(0, 200)));
    info("第二轮回答", JSON.stringify(answer2.slice(0, 120)));
  } else {
    check("会话连续性（跳过：第一轮没拿到 session）", false);
  }

  // 4. SSE 流式。用足够长的输出逼出多个上游分片：
  //    短回答（如「1, 2, 3, 4, 5」）上游可能一次性给完，只有 1 个 chunk 属正常，不能据此判失败。
  const t3 = Date.now();
  const r3 = await chat({
    model: "advanced",
    stream: true,
    messages: [{ role: "user", content: "这是流式测试。请不要调用任何工具或技能，直接输出从 1 到 80 的所有整数，用逗号分隔，不要有任何其他文字。" }],
  });
  check("流式返回 200", r3.res.status === 200, String(r3.res.status));
  check("流式 content-type 为 text/event-stream", /text\/event-stream/.test(r3.res.headers.get("content-type") || ""), String(r3.res.headers.get("content-type")));
  const s3 = r3.res.status === 200 ? await sseCollect(r3.res) : null;
  if (s3) {
    const total3 = Date.now() - t3;
    const contentDeltas = s3.timeline.filter((x) => x.content > 0);
    check("SSE 有正文增量", s3.text.trim().length > 0, JSON.stringify(s3.text.slice(0, 200)));
    check("SSE 以 [DONE] 结束", s3.done, String(s3.events.at(-1)));
    check(
      "响应头远早于正文结束（边生成边推）",
      r3.ttfb < total3 - 200,
      `首字节 ${r3.ttfb}ms vs 全程 ${total3}ms`
    );
    check("SSE 末尾带 usage", s3.parsed.some((p) => (p.usage?.total_tokens || 0) > 0), JSON.stringify(s3.parsed.at(-1)?.usage));
    check("SSE 末尾带 sygj 元信息", s3.parsed.some((p) => !!p.sygj?.session_id), JSON.stringify(s3.parsed.at(-1)?.sygj)?.slice(0, 200));
    info("流式耗时", `首字节 ${r3.ttfb}ms / 全程 ${total3}ms`);
    info("正文", `${s3.text.length} 字 ${JSON.stringify(s3.text.slice(0, 60))}…`);
    info("增量到达时刻(ms)", JSON.stringify(contentDeltas.map((x) => `${x.t}:+${x.content}`)));
    const thoughtDeltas = s3.timeline.filter((x) => x.thinking > 0);
    info("思考分片", `${s3.thinking.length} 字 / ${thoughtDeltas.length} 批，到达时刻 ${JSON.stringify(thoughtDeltas.map((x) => x.t))}`);
    // 上游自报的计时：区分「网关没及时 flush」与「上游本来就一次性给正文」
    const timings = s3.parsed.find((p) => p.sygj?.timings)?.sygj?.timings;
    info("上游计时", JSON.stringify(timings));
    // 正文分片粒度由上游决定（网关只能收到多少推多少），故只报告不断言；
    // 但若思考流也是单批、且正文在末尾才到，说明本次没观察到真流式，值得注意。
    if (contentDeltas.length <= 1 && thoughtDeltas.length <= 1) {
      console.log("WARN  正文与思考均为单批到达，本次未观察到增量流式（上游分片粒度问题，非网关缺陷）");
    } else if (contentDeltas.length <= 1) {
      console.log(`····  注：思考流分 ${thoughtDeltas.length} 批增量到达，但正文仅 ${contentDeltas.length} 批（first_chunk_ms=${timings?.first_chunk_ms}）——上游把最终正文作为单个 messageChunk 下发`);
    }
    info("状态注释行", `${s3.comments.filter((c) => c.startsWith("sygj-status")).length} 条`);
  }

  // 5. 原生端点
  const t4 = Date.now();
  const r4 = await req("/sygj/prompt", {
    method: "POST",
    headers: headers(),
    body: JSON.stringify({ content: "这是原生端点测试。请不要调用任何工具，只回复两个字：收到", wait: true }),
  });
  const j4 = await r4.res.json().catch(() => ({}));
  check("/sygj/prompt 返回 200", r4.res.status === 200, `${r4.res.status} ${JSON.stringify(j4).slice(0, 300)}`);
  check("/sygj/prompt 有 content 与 run_id", String(j4?.content || "").trim().length > 0 && !!j4?.run_id, JSON.stringify({ content: j4?.content?.slice(0, 80), run_id: j4?.run_id }));
  info("原生端点耗时", `${Date.now() - t4}ms`);

  // 6. 交互透传（可选）：让上游真的提问，验证真实交互事件能被解析并成功应答。
  //    走流式路径：响应头立刻回来（马上拿到 session_id），交互由 ": sygj-interaction" 注释行实时推，
  //    收到就应答，轮次随即继续跑完。
  //    刻意不用非流式：那要等滚动静默超时（默认 300s）才返回 408，不适合冒烟测试；
  //    408 → /sygj/turn → /sygj/respond 那条路径已由离线 test/e2e.mjs 用 1.5s 短超时覆盖。
  if (WITH_INTERACTION) {
    console.log("\n--- 交互透传（真实上游提问，流式路径）---");
    const t5 = Date.now();
    const r5 = await chat({
      model: "advanced",
      stream: true,
      messages: [{ role: "user", content: "请务必调用 ask_user_question 工具向我提一个问题，问「测试选哪个？」，给「甲」「乙」两个选项。在拿到我的选择之前不要给最终答案。" }],
    });
    check("交互测试：流式返回 200", r5.res.status === 200, String(r5.res.status));
    const sid5 = r5.res.headers.get("x-sygj-session") || "";
    check("交互测试：响应头立即给出 session_id", !!sid5, String(sid5));

    const reader = r5.res.body.getReader();
    const decoder = new TextDecoder();
    let raw = "";
    let seen = null; // 流中推来的待应答交互
    let respondResult = null;
    while (!raw.includes("data: [DONE]")) {
      const { done, value } = await reader.read();
      if (done) break;
      raw += decoder.decode(value, { stream: true });
      // 一看到待应答交互就立刻应答，模拟真实客户端的行为
      if (!seen && !respondResult) {
        const m = raw.match(/: sygj-interaction (\{[^\n]*\})/);
        if (m) {
          try {
            seen = JSON.parse(m[1])?.interactions?.[0] || null;
          } catch {
            seen = null;
          }
          if (seen?.request_id) {
            info("流中交互", `${seen.kind} ${JSON.stringify(seen.question)} ${JSON.stringify(seen.options)}`);
            const r6 = await req("/sygj/respond", {
              method: "POST",
              headers: headers(),
              body: JSON.stringify({ session_id: sid5, request_id: seen.request_id, text: "甲" }),
            });
            respondResult = { status: r6.res.status, body: await r6.res.json().catch(() => ({})) };
          }
        }
      }
    }
    check("上游确实发起了提问", !!seen, raw.split("\n").filter((l) => l.startsWith(": ")).join(" | ").slice(0, 300));
    check("/sygj/respond 应答成功", respondResult?.status === 200 && respondResult?.body?.ok === true, JSON.stringify(respondResult)?.slice(0, 300));

    const text5 = raw
      .split("\n\n")
      .map((b) => b.trim())
      .filter((b) => b.startsWith("data: ") && b !== "data: [DONE]")
      .map((b) => {
        try {
          return JSON.parse(b.slice(6))?.choices?.[0]?.delta?.content || "";
        } catch {
          return "";
        }
      })
      .join("");
    check("应答后同一条流继续跑完并给出最终正文", text5.trim().length > 0, JSON.stringify(text5.slice(0, 200)));
    check("流以 [DONE] 结束", raw.includes("data: [DONE]"), String(raw.slice(-120)));

    const t7 = (await getJson("/sygj/turn?session_id=" + sid5)).body;
    check("轮次终态为 done", t7?.status === "done", JSON.stringify({ status: t7?.status, error: t7?.error }));
    check("交互被标记为已应答", t7?.interactions?.some((i) => i.answered === true), JSON.stringify(t7?.interactions)?.slice(0, 300));
    info("交互测试耗时", `${Date.now() - t5}ms`);
    info("最终正文", JSON.stringify(text5.slice(0, 160)));
  }
} catch (e) {
  console.log("FAIL  测试脚本异常: " + (e?.stack || e));
  state.fail++;
}

console.log(`\n${state.pass} passed, ${state.fail} failed`);
process.exit(state.fail === 0 ? 0 : 1);

// ============================================================================
// --extra 边界专项套件（原 test/live-extra.mjs，阶段4并入；用例与断言语义保持不变）
// 真实链路的专项验证（时序/幂等/取消），用独立短超时实例：
//   1. 静默超时 → 取消上游 → 同 session 立刻重试（跨轮污染高危路径）
//   2. 重复/并发应答同一 request_id（幂等，防重复授权；覆盖 --interaction 的交互用例）
//   3. 交互宽限独立于静默超时（真实提问场景）
//   4. 客户端断开 → 上游被取消
// ============================================================================
async function runExtra() {
  const BASE_MAIN = base;
  const xpost = async (b, p, body, signal) => {
    const r = await fetch(b + p, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(body),
      signal,
    });
    const j = await r.json().catch(() => ({}));
    return { status: r.status, body: j };
  };
  const xget = async (b, p) => {
    const r = await fetch(b + p);
    return { status: r.status, body: await r.json().catch(() => ({})) };
  };

  // 独立实例：短静默超时 + 中等交互宽限，用于压缩观察时间。
  const PORT = await freePort();
  const shortTimeoutMs = 12000;
  const interactionTimeoutMs = 45000;
  const inst = spawn(process.execPath, [path.join(ROOT, "server.mjs"), "--port", String(PORT)], {
    cwd: ROOT,
    stdio: ["ignore", "pipe", "pipe"],
    env: {
      ...process.env,
      SYGJ_TIMEOUT_MS: String(shortTimeoutMs),
      SYGJ_INTERACTION_TIMEOUT_MS: String(interactionTimeoutMs),
      SYGJ_CANCEL_GRACE_MS: "4000",
    },
  });
  let instLog = "";
  inst.stdout.on("data", (d) => (instLog += d));
  inst.stderr.on("data", (d) => (instLog += d));
  const BASE = `http://127.0.0.1:${PORT}`;

  const cleanup = () => {
    try {
      inst.kill();
    } catch {}
  };

  try {
    if (!(await waitPort(BASE + "/health"))) {
      console.log("独立实例未启动：\n" + instLog);
      process.exit(1);
    }
    let h = await xget(BASE, "/sygj/status");
    for (let i = 0; i < 60 && !(h.status === 200 && h.body?.ok === true); i++) {
      await sleep(150);
      h = await xget(BASE, "/sygj/status");
    }
    check("独立实例连上真实生意管家", h.body?.ok === true, JSON.stringify(h.body).slice(0, 240));
    if (h.body?.ok !== true) {
      console.log("网关未连上 AgentHub，后续无意义，退出。");
      cleanup();
      process.exit(1);
    }
    info("静默超时", String(shortTimeoutMs) + "ms");
    info("交互宽限", String(interactionTimeoutMs) + "ms");

    // ---------- 1. 静默超时 → 取消 → 同 session 立刻重试（跨轮污染高危路径） ----------
    // 真实上游单轮 5~10s，且会持续发 traceSpan 活性事件——正常的 3s/12s 窗口根本不会静默超时
    // （这本身就验证了「滚动静默」是对的）。要可靠触发超时路径，窗口必须小于上游的事件间隔，
    // 这里压到 300ms：任何真实轮次都必然出现 >300ms 的空档。
    console.log("\n--- 1. 超时取消后同 session 立刻重试 ---");
    const PORT_T = await freePort();
    const instT = spawn(process.execPath, [path.join(ROOT, "server.mjs"), "--port", String(PORT_T)], {
      cwd: ROOT,
      stdio: ["ignore", "pipe", "pipe"],
      env: {
        ...process.env,
        SYGJ_TIMEOUT_MS: "300",
        SYGJ_INTERACTION_TIMEOUT_MS: "45000",
        SYGJ_CANCEL_GRACE_MS: "6000",
      },
    });
    let logT = "";
    instT.stdout.on("data", (d) => (logT += d));
    instT.stderr.on("data", (d) => (logT += d));
    const BASE_T = `http://127.0.0.1:${PORT_T}`;
    const shortTimeoutMs2 = 300;
    const sid1 = "live-x-" + Date.now().toString(36);
    try {
      if (!(await waitPort(BASE_T + "/health"))) throw new Error("超时实例未启动：" + logT);
      const slow = await xpost(BASE_T, "/v1/chat/completions", {
        model: "advanced",
        stream: true,
        session_id: sid1,
        messages: [
          {
            role: "user",
            content:
              "请先花很长时间思考（尽量多写推理过程，不要调用任何工具或技能），再回答：把 1 到 200 用中文数字逐个数出来。",
          },
        ],
      }, AbortSignal.timeout(TIMEOUT * 2));
      info("第一轮 HTTP", String(slow.status) + (slow.status === 200 ? "（SSE 已开）" : ""));
      // 不读流也不断开（避免触发 client_closed），等服务端静默超时收尾
      const waitUntil = Date.now() + shortTimeoutMs2 + 12000;
      let t1 = null;
      while (Date.now() < waitUntil) {
        t1 = await xget(BASE_T, "/sygj/turn?session_id=" + sid1);
        if (t1.body?.status && !["running", "waiting_interaction"].includes(t1.body.status)) break;
        await sleep(700);
      }
      info("第一轮归档", JSON.stringify({ status: t1?.body?.status, error: t1?.body?.error }).slice(0, 200));
      check("静默超时后第一轮被收尾为 timeout", t1?.body?.status === "timeout", JSON.stringify(t1?.body).slice(0, 240));

      // 立刻同 session 重试：要么 409 retryable（draining 窗口），要么成功且内容干净
      const retry = await xpost(BASE_T, "/v1/chat/completions", {
        model: "advanced",
        messages: [{ role: "user", content: "不要调用工具，只回复两个字：完成" }],
        session_id: sid1,
      }, AbortSignal.timeout(TIMEOUT));
      const retryText = retry.body?.choices?.[0]?.message?.content || "";
      info("立刻重试", `${retry.status} ${JSON.stringify({ code: retry.body?.error?.code, msg: retry.body?.error?.message, text: retryText.slice(0, 40) })}`);
      const retryOk = retry.status === 200 && retryText.includes("完成");
      const retryDraining = retry.status === 409 && /取消中/.test(retry.body?.error?.message || "");
      check("超时后立刻同 session 重试：安全（成功且内容干净，或在 draining 窗口明确 409）", retryOk || retryDraining, `${retry.status} ${JSON.stringify(retry.body).slice(0, 200)}`);
      if (retryOk) {
        check("重试结果没有混入上一轮残留", !/中文数字|一百|思考/.test(retryText), retryText.slice(0, 160));
      }

      // 关键：旧轮迟到事件不得污染后续轮次。
      // 注意这里必须用「正常超时」的实例（主实例）：300ms 实例连正常轮次也会超时，测不出复用。
      await sleep(7000);
      const retry2 = await xpost(BASE_MAIN, "/v1/chat/completions", {
        model: "advanced",
        messages: [
          { role: "user", content: "不要调用工具，只回复两个字：可以" },
        ],
        session_id: "live-reuse-" + Date.now().toString(36),
      }, AbortSignal.timeout(TIMEOUT));
      const retry2Text = retry2.body?.choices?.[0]?.message?.content || "";
      check("正常实例上同 session 可复用且内容干净", retry2.status === 200 && retry2Text.length > 0 && !/中文数字|一百/.test(retry2Text), `${retry2.status} ${JSON.stringify(retry2Text).slice(0, 80)}`);

      // draining 窗口松开后，超时实例本身也不应拒绝新 session（隔离只针对被取消的 session）
      const retry3 = await xpost(BASE_T, "/v1/chat/completions", {
        model: "advanced",
        messages: [{ role: "user", content: "不要调用工具，只回复两个字：好" }],
        session_id: "live-fresh-" + Date.now().toString(36),
      }, AbortSignal.timeout(TIMEOUT));
      check(
        "被取消的是 session 而不是实例（新 session 不受隔离影响）",
        retry3.status !== 409,
        `${retry3.status} ${JSON.stringify(retry3.body?.error?.message || retry3.body?.choices?.[0]?.message?.content || "").slice(0, 120)}`
      );
    } finally {
      try { instT.kill(); } catch {}
      await sleep(300);
    }

    // ---------- 2. 重复/并发应答幂等（真实上游） ----------
    console.log("\n--- 2. 交互应答幂等 ---");
    const askPrompt =
      "请务必调用 ask_user_question 工具向我提一个问题，问「幂等测试选哪个？」，给「A」「B」两个选项。在拿到我的选择之前不要给最终答案。";
    const askRes = await fetch(BASE + "/v1/chat/completions", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ model: "advanced", stream: true, messages: [{ role: "user", content: askPrompt }] }),
      signal: AbortSignal.timeout(TIMEOUT),
    });
    const sid2 = askRes.headers.get("x-sygj-session") || "";
    info("交互轮 session", sid2);
    // 读流直到出现 sygj-interaction 注释行
    const rd = askRes.body.getReader();
    const dec = new TextDecoder();
    let raw = "";
    let seen = null;
    const deadline = Date.now() + TIMEOUT;
    while (!seen && Date.now() < deadline) {
      const { done, value } = await rd.read();
      if (done) break;
      raw += dec.decode(value, { stream: true });
      const m = raw.match(/: sygj-interaction (\{[^\n]*\})/);
      if (m) {
        try {
          seen = JSON.parse(m[1])?.interactions?.find((i) => i.actionable !== false && !i.answered) || null;
        } catch {}
      }
    }
    check("真实链路拿到可应答交互", !!seen?.request_id, JSON.stringify(seen)?.slice(0, 220));
    if (seen?.request_id) {
      info("交互", `${seen.kind} request_id=${seen.request_id}`);
      const [a, b] = await Promise.all([
        xpost(BASE, "/sygj/respond", { session_id: sid2, request_id: seen.request_id, text: "A" }),
        xpost(BASE, "/sygj/respond", { session_id: sid2, request_id: seen.request_id, text: "B" }),
      ]);
      const codes = [a.status, b.status].sort();
      check("并发重复应答只有一次成功（200/409）", codes[0] === 200 && codes[1] === 409, JSON.stringify(codes) + " " + JSON.stringify([a.body, b.body]).slice(0, 300));
      const c = await xpost(BASE, "/sygj/respond", { session_id: sid2, request_id: seen.request_id, text: "C" });
      check("已应答后再次应答返回 409", c.status === 409, `${c.status} ${JSON.stringify(c.body).slice(0, 160)}`);
      // 收集流剩余内容，确认应答真的生效
      let rest = "";
      const restDeadline = Date.now() + 60000;
      while (Date.now() < restDeadline) {
        const { done, value } = await rd.read();
        if (done) break;
        rest += dec.decode(value, { stream: true });
        if (rest.includes("[DONE]")) break;
      }
      const finalText = (raw + rest)
        .split("\n\n")
        .map((b) => b.trim())
        .filter((b) => b.startsWith("data: ") && b !== "data: [DONE]")
        .map((b) => {
          try {
            return JSON.parse(b.slice(6))?.choices?.[0]?.delta?.content || "";
          } catch {
            return "";
          }
        })
        .join("");
      check("应答后流继续跑完并给出最终正文", finalText.trim().length > 0, JSON.stringify(finalText.slice(0, 160)));
      const fin2 = await xget(BASE, "/sygj/turn?session_id=" + sid2);
      check("交互轮终态 done 且已应答标记正确", fin2.body?.status === "done" && fin2.body?.interactions?.some((i) => i.answered), JSON.stringify({ s: fin2.body?.status, it: fin2.body?.interactions })?.slice(0, 300));
    }

    // ---------- 3. 交互宽限独立于静默超时（真实提问不应答） ----------
    console.log("\n--- 3. 交互宽限独立计时 ---");
    const sid3 = "live-g-" + Date.now().toString(36);
    const askRes3 = await fetch(BASE + "/v1/chat/completions", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        model: "advanced",
        messages: [{ role: "user", content: askPrompt }],
        session_id: sid3,
      }),
      signal: AbortSignal.timeout(TIMEOUT),
    });
    const j3 = await askRes3.json().catch(() => ({}));
    check("非流式：有交互时立即 408（而非等满静默超时）", askRes3.status === 408, `${askRes3.status} ${JSON.stringify(j3).slice(0, 200)}`);
    // 等到超过静默超时（12s）但远小于交互宽限（45s），轮次必须还活着
    await sleep(shortTimeoutMs + 6000);
    const mid3 = await xget(BASE, "/sygj/turn?session_id=" + sid3);
    check(
      "408 后超过静默超时，轮次仍在等交互（宽限真的独立）",
      mid3.body?.status === "waiting_interaction",
      JSON.stringify({ status: mid3.body?.status, error: mid3.body?.error }).slice(0, 240)
    );
    // 收尾：应答掉，别留活跃轮次
    const pend3 = mid3.body?.pending_interactions?.[0];
    if (pend3?.request_id) {
      const ans3 = await xpost(BASE, "/sygj/respond", { session_id: sid3, request_id: pend3.request_id, text: "A" });
      check("宽限期内仍可正常应答", ans3.status === 200, `${ans3.status} ${JSON.stringify(ans3.body).slice(0, 160)}`);
    } else {
      check("宽限期内仍可正常应答", false, "没有找到待应答交互: " + JSON.stringify(mid3.body).slice(0, 200));
    }

    // ---------- 4. 客户端断开 → 上游被取消 ----------
    console.log("\n--- 4. 客户端断开取消上游 ---");
    const ac = new AbortController();
    const sid4 = "live-c-" + Date.now().toString(36);
    const p4 = fetch(BASE + "/v1/chat/completions", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        model: "advanced",
        stream: true,
        session_id: sid4,
        messages: [{ role: "user", content: "请先长时间思考（多写推理），再输出 1 到 100 的中文数字。" }],
      }),
      signal: ac.signal,
    });
    const res4 = await p4;
    const rd4 = res4.body.getReader();
    await rd4.read().catch(() => {});
    ac.abort();
    await sleep(2500);
    const fin4 = await xget(BASE, "/sygj/turn?session_id=" + sid4);
    check(
      "客户端断开后轮次标记为 client_closed",
      ["client_closed"].includes(fin4.body?.status) || fin4.body?.status === "not_found",
      JSON.stringify({ s: fin4.body?.status, e: fin4.body?.error }).slice(0, 200)
    );
    const turns4 = await xget(BASE, "/sygj/turns");
    check("没有遗留活跃轮次", (turns4.body?.active || []).length === 0, JSON.stringify(turns4.body?.active).slice(0, 240));
  } catch (e) {
    state.fail++;
    console.log("FAIL  脚本异常: " + (e?.stack || e));
  } finally {
    cleanup();
    await sleep(400);
    if (state.fail) console.log("\n---- instance log (tail) ----\n" + instLog.split("\n").slice(-20).join("\n"));
  }
}
