// test/_helpers.mjs — 测试共享工具（零依赖）：check 计数器 / freePort / waitPort / sseCollect / sleep。
// 阶段4抽取：原先 freePort/waitPort 在 e2e/live-extra/live-liveness 三处逐字重复，
// check 在 e2e/live/live-extra 三处重复，SSE 解析在 e2e 与 live 各一份（live 版是超集，统一用它）。
import http from "node:http";

export const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

/**
 * 断言计数器。用法：
 *   const { check, state } = createChecker();
 *   check("名称", 条件, "失败时的补充信息");
 *   结束时读 state.pass / state.fail（脚本异常时可直接 state.fail++）。
 */
export function createChecker() {
  const state = { pass: 0, fail: 0 };
  const check = (name, cond, extra = "") => {
    if (cond) {
      state.pass++;
      console.log("PASS  " + name);
    } else {
      state.fail++;
      console.log("FAIL  " + name + (extra ? "\n      " + extra : ""));
    }
  };
  return { check, state };
}

/** 让内核分配一个空闲端口再释放（避免固定端口被占用导致整组用例被静默跳过）。 */
export async function freePort() {
  const srv = http.createServer(() => {});
  await new Promise((r) => srv.listen(0, "127.0.0.1", r));
  const p = srv.address().port;
  await new Promise((r) => srv.close(r));
  return p;
}

/** 轮询 url 直到可访问。e2e 用 (60, 100) 快节奏；活体测试用默认 (80, 150)。 */
export async function waitPort(url, tries = 80, intervalMs = 150) {
  for (let i = 0; i < tries; i++) {
    try {
      await fetch(url);
      return true;
    } catch {
      await sleep(intervalMs);
    }
  }
  return false;
}

/**
 * SSE 收集（原 live.mjs 版，e2e 所需 raw/events/comments/text 是其子集）：
 * 注释行（: sygj-xxx）与 data 事件分开收集；边读边按块切分，
 * 记录每个正文/思考增量的到达时刻（timeline），用于判断是否真流式。
 */
export async function sseCollect(res) {
  const t0 = Date.now();
  const reader = res.body.getReader();
  const decoder = new TextDecoder();
  let raw = "";
  let consumed = 0;
  const blocks = [];
  const timeline = []; // {t, content, thinking}
  let readT = 0; // 当前这次网络读的时刻，同一次读到的多个块合并成一条
  const take = (block) => {
    blocks.push(block);
    if (block.startsWith(": ") || block === "data: [DONE]") return;
    let p;
    try {
      p = JSON.parse(block.replace(/^data: /, ""));
    } catch {
      return;
    }
    const d = p?.choices?.[0]?.delta || {};
    const content = (d.content || "").length;
    const thinking = (d.reasoning_content || "").length;
    if (content || thinking) {
      const last = timeline.at(-1);
      if (last && last.t === readT) {
        last.content += content;
        last.thinking += thinking;
      } else {
        timeline.push({ t: readT, content, thinking });
      }
    }
  };
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    readT = Date.now() - t0;
    raw += decoder.decode(value, { stream: true });
    let idx;
    while ((idx = raw.indexOf("\n\n", consumed)) >= 0) {
      const block = raw.slice(consumed, idx).trim();
      consumed = idx + 2;
      if (block) take(block);
    }
  }
  const comments = blocks.filter((b) => b.startsWith(": ")).map((b) => b.slice(2));
  const events = blocks.filter((b) => !b.startsWith(": ")).map((b) => b.replace(/^data: /, ""));
  const parsed = events.filter((e) => e !== "[DONE]").map((e) => {
    try {
      return JSON.parse(e);
    } catch {
      return null;
    }
  }).filter(Boolean);
  return {
    raw,
    comments,
    events,
    parsed,
    timeline,
    ms: Date.now() - t0,
    text: parsed.map((p) => p.choices?.[0]?.delta?.content || "").join(""),
    thinking: parsed.map((p) => p.choices?.[0]?.delta?.reasoning_content || "").join(""),
    done: events.at(-1) === "[DONE]",
  };
}
