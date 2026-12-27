// test/unit.mjs — 纯函数最小单测（零依赖，不启动服务/不联网）：协议转换、history 预算、SSE 编码、应答校验。
// 用法：node test/unit.mjs
import { createChecker } from "./_helpers.mjs";
import {
  errBody,
  messageText,
  encodeSseData,
  encodeSseComment,
  budgetHistory,
  buildHistory,
  respondPayloadError,
  newCompletionId,
} from "../lib/openai.mjs";

const { check, state } = createChecker();

// ------------------------------ messageText ------------------------------

check("messageText：字符串 content 原样返回", messageText({ content: "你好" }) === "你好");
check(
  "messageText：多模态 text/input_text/image_url 拼接，忽略未知 part",
  messageText({
    content: [
      { type: "text", text: "第一行" },
      "直接字符串",
      { type: "input_text", text: "第二行" },
      { type: "image_url", image_url: { url: "https://example/a.png" } },
      { type: "unknown", text: "丢弃" },
      null,
    ],
  }) === "第一行\n直接字符串\n第二行\n[图片] https://example/a.png"
);
check("messageText：空/缺失 content 返回空串", messageText({}) === "" && messageText({ content: [] }) === "");
check("messageText：空 image_url 仅保留 [图片] 标记", messageText({ content: [{ type: "image_url" }] }) === "[图片]");

// ------------------------------ budgetHistory ------------------------------

{
  const list = [
    { role: "user", content: "u1" },
    { role: "assistant", content: "a1" },
  ];
  const got = budgetHistory(list, 0, 0);
  check("budgetHistory：0 表示不限制，原顺序保留", JSON.stringify(got) === JSON.stringify(list));
  check("budgetHistory：返回新对象，不修改入参", got !== list && got[0] !== list[0] && list[0].content === "u1");
}

{
  // 单条截断并加标记（300 + 5 字符标记）
  const list = [
    { role: "user", content: "a".repeat(10) },
    { role: "assistant", content: "b".repeat(500) },
  ];
  const got = budgetHistory(list, 1000, 300);
  check(
    "budgetHistory：单条超 itemMax 截断并加 …[截断]",
    got.length === 2 &&
      got[0].content === "a".repeat(10) &&
      got[1].content.length === 305 &&
      got[1].content.startsWith("b".repeat(300)) &&
      got[1].content.endsWith("…[截断]"),
    JSON.stringify(got.map((x) => x.content.length))
  );
}

{
  // 总预算从最近往前保留，更早整条丢弃
  const list = [
    { role: "user", content: "1".repeat(400) },
    { role: "assistant", content: "2".repeat(400) },
    { role: "user", content: "3".repeat(400) },
  ];
  const got = budgetHistory(list, 1000, 0);
  check(
    "budgetHistory：总预算从最近往前保留，超出即丢弃更早整条",
    got.length === 2 && got[0].content[0] === "2" && got[1].content[0] === "3",
    JSON.stringify(got.map((x) => x.content[0] + ":" + x.content.length))
  );
  const total = got.reduce((n, x) => n + x.content.length, 0);
  check("budgetHistory：裁剪后总长不超过 maxChars", total <= 1000, String(total));
}

{
  // 最近一条自身超总预算：截断到 budget（含标记）
  const list = [{ role: "user", content: "x".repeat(5000) }];
  const got = budgetHistory(list, 100, 0);
  check(
    "budgetHistory：最近一条自身超总预算时截断到 budget",
    got.length === 1 && got[0].content.length === 100 && got[0].content.endsWith("…[截断]"),
    `len=${got[0]?.content.length}`
  );
  const tiny = budgetHistory(list, 5, 0);
  check("budgetHistory：budget 小于标记长度时不为负长度", tiny.length === 1 && tiny[0].content === "…[截断]", JSON.stringify(tiny[0]?.content));
}

// ------------------------------ buildHistory ------------------------------

{
  const lastUser = { role: "user", content: "最后问题" };
  const messages = [
    { role: "system", content: "系统指令" },
    { role: "user", content: "  第一问  " },
    { role: "assistant", content: "" },
    { role: "assistant", content: [{ type: "text", text: "第一答" }] },
    { role: "tool", content: "工具结果" },
    { role: "system", content: "第二条系统" },
    lastUser,
  ];
  const got = buildHistory(messages, lastUser, 100000, 20000);
  check(
    "buildHistory：只保留最后一条 user 之前的 user/assistant 并 trim",
    JSON.stringify(got) === JSON.stringify([
      { role: "user", content: "第一问" },
      { role: "assistant", content: "第一答" },
    ]),
    JSON.stringify(got)
  );
  const none = buildHistory([lastUser], lastUser, 100000, 20000);
  check("buildHistory：只有最后一条 user 时 history 为空", Array.isArray(none) && none.length === 0);
  const missing = buildHistory([{ role: "user", content: "a" }], { role: "user", content: "不在列表" }, 0, 0);
  check("buildHistory：lastUser 不在 messages 时 prior 为空（不会把全部历史带上）", missing.length === 0);
}

{
  // 最多 40 条 + 预算参数透传
  const msgs = [];
  for (let i = 0; i < 45; i++) msgs.push({ role: i % 2 ? "assistant" : "user", content: `m${i}` });
  const lastUser = { role: "user", content: "最后" };
  msgs.push(lastUser);
  const got = buildHistory(msgs, lastUser, 100000, 20000);
  check("buildHistory：最多保留最近 40 条", got.length === 40 && got[0].content === "m5" && got[39].content === "m44", `${got.length} ${got[0]?.content} ${got[39]?.content}`);
  const budgeted = buildHistory(msgs, lastUser, 50, 4);
  const total = budgeted.reduce((n, x) => n + x.content.length, 0);
  check(
    "buildHistory：字符预算透传给 budgetHistory（单条截断 + 总预算）",
    budgeted.length > 0 && total <= 50 && budgeted.every((x) => x.content.length <= 4 + "…[截断]".length),
    `len=${budgeted.length} total=${total}`
  );
}

// ------------------------------ SSE 编码 ------------------------------

check("encodeSseData：对象 JSON 化并加 data: 前缀与双换行", encodeSseData({ a: 1, b: "中文" }) === 'data: {"a":1,"b":"中文"}\n\n');
check("encodeSseData：字符串原样（用于 [DONE]）", encodeSseData("[DONE]") === "data: [DONE]\n\n");
check("encodeSseComment：注释帧格式 : sygj-<name> <json>", encodeSseComment("keepalive", { status: "running", idle_ms: 12 }) === ': sygj-keepalive {"status":"running","idle_ms":12}\n\n');
check("encodeSseData：不破坏换行转义", encodeSseData({ t: "a\nb" }) === 'data: {"t":"a\\nb"}\n\n');

// ------------------------------ respondPayloadError ------------------------------

check("respondPayloadError：permission 需布尔 granted", /granted/.test(respondPayloadError("permission", {})) && respondPayloadError("permission", { granted: true }) === null && /granted/.test(respondPayloadError("permission", { granted: "true" })));
check("respondPayloadError：planApproval/batchJobApproval 需布尔 approved", /approved/.test(respondPayloadError("planApproval", {})) && respondPayloadError("batchJobApproval", { approved: false }) === null);
check(
  "respondPayloadError：userQuestion 需非空 text 或非空对象 answers",
  /text|answers/.test(respondPayloadError("userQuestion", {})) &&
    /text|answers/.test(respondPayloadError("userQuestion", { text: "  " })) &&
    /text|answers/.test(respondPayloadError("userQuestion", { answers: {} })) &&
    /text|answers/.test(respondPayloadError("userQuestion", { answers: [] })) &&
    respondPayloadError("userQuestion", { text: "A" }) === null &&
    respondPayloadError("userQuestion", { answers: { q: "A" } }) === null
);
check(
  "respondPayloadError：select 需数组 selected/files 或布尔 skip",
  /selected|skip/.test(respondPayloadError("productSelect", {})) &&
    respondPayloadError("imageSelect", { selected: [] }) === null &&
    respondPayloadError("videoSelect", { skip: true }) === null &&
    /files|skip/.test(respondPayloadError("fileSelect", {})) &&
    respondPayloadError("fileSelect", { files: ["a"] }) === null &&
    respondPayloadError("unknownKind", {}) === null
);

// ------------------------------ 其他协议辅助 ------------------------------

{
  const b = errBody("坏了", "invalid_request_error", "400");
  check(
    "errBody：OpenAI 错误信封结构",
    b.error.message === "坏了" && b.error.type === "invalid_request_error" && b.error.code === "400" && b.error.param === null,
    JSON.stringify(b)
  );
  const id = newCompletionId();
  check("newCompletionId：chatcmpl_ + 32 位 hex（无连字符）", /^chatcmpl_[0-9a-f]{32}$/.test(id), id);
}

console.log(`\n${state.pass} passed, ${state.fail} failed`);
process.exit(state.fail ? 1 : 0);
