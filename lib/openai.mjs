// lib/openai.mjs — OpenAI 兼容协议转换与响应编码（纯函数为主，从 server.mjs 拆出）。
// 注意：本模块不读取全局配置、不启动服务，便于离线单测（test/unit.mjs）。
import { randomUUID } from "node:crypto";

/** 写 JSON 响应（客户端已断开/响应已结束时静默跳过）。 */
export function json(res, status, body, extraHeaders = {}) {
  if (res.writableEnded || res.destroyed) return;
  const data = JSON.stringify(body);
  try {
    res.writeHead(status, {
      "content-type": "application/json; charset=utf-8",
      "content-length": Buffer.byteLength(data),
      ...extraHeaders,
    });
    res.end(data);
  } catch {
    // 客户端在写之前已断开：静默丢弃，不要让 ERR_STREAM_DESTROYED 冒泡。
  }
}

/** OpenAI 风格错误响应体。 */
export function errBody(message, type = "sygj_error", code = null) {
  return { error: { message, type, code, param: null } };
}

/** 从 OpenAI message.content（字符串或多模态 part 数组）提取纯文本。 */
export function messageText(m) {
  if (typeof m.content === "string") return m.content;
  if (Array.isArray(m.content)) {
    return m.content
      .map((part) => {
        if (typeof part === "string") return part;
        if (part?.type === "text" || part?.type === "input_text") return part.text || "";
        if (part?.type === "image_url") return `[图片] ${part.image_url?.url || ""}`.trim();
        return "";
      })
      .filter(Boolean)
      .join("\n");
  }
  return "";
}

/** 写 SSE 响应头。 */
export function sseHead(res) {
  res.writeHead(200, {
    "content-type": "text/event-stream; charset=utf-8",
    "cache-control": "no-cache, no-transform",
    connection: "keep-alive",
    "x-accel-buffering": "no",
  });
}

/** 纯编码：一条 SSE data 帧（对象 JSON 化；字符串原样，用于 [DONE]）。 */
export function encodeSseData(obj) {
  return `data: ${typeof obj === "string" ? obj : JSON.stringify(obj)}\n\n`;
}

/** 纯编码：一条 SSE 注释帧（: sygj-<name> <json>）。 */
export function encodeSseComment(name, obj) {
  return `: sygj-${name} ${JSON.stringify(obj)}\n\n`;
}

/** 写一条 SSE data 帧。 */
export function sseSend(res, obj) {
  res.write(encodeSseData(obj));
}

/**
 * history 字符预算：从最近往前保留，单条超 itemMax 截断并加标记，总字符超 maxChars 丢弃更早条目
 * （最近一条自身就超总预算时截断到 budget）。maxChars / itemMax 为 0 表示不限制。
 */
export function budgetHistory(list, maxChars = 0, itemMax = 0) {
  const marker = "…[截断]";
  const out = [];
  let total = 0;
  for (let i = list.length - 1; i >= 0; i--) {
    let text = String(list[i].content ?? "");
    if (itemMax > 0 && text.length > itemMax) text = text.slice(0, itemMax) + marker;
    if (maxChars > 0 && total + text.length > maxChars) {
      if (out.length) break;
      text = text.slice(0, Math.max(0, maxChars - marker.length)) + marker;
    }
    out.push({ role: list[i].role, content: text });
    total += text.length;
  }
  return out.reverse();
}

/** 把 OpenAI 的 messages 转成生意管家的 history（不含最后一条 user，最近 40 条并按字符预算裁剪）。 */
export function buildHistory(messages, lastUser, maxChars = 0, itemMax = 0) {
  const idx = messages.lastIndexOf(lastUser);
  const prior = idx === -1 ? [] : messages.slice(0, idx);
  const history = [];
  for (const m of prior) {
    if (m.role !== "user" && m.role !== "assistant") continue;
    const text = messageText(m).trim();
    if (!text) continue;
    history.push({ role: m.role, content: text });
  }
  // 只保留最近 40 条，再按总字符/单条预算从最近向前裁剪，避免超长历史直接塞给上游。
  return budgetHistory(history.slice(-40), maxChars, itemMax);
}

/** 按交互类型校验 /sygj/respond 必填字段：缺失时返回错误文案，合法返回 null（原文搬自 server.mjs）。 */
export function respondPayloadError(kind, body) {
  switch (kind) {
    case "permission":
      if (typeof body.granted !== "boolean") return "permission 交互必须传布尔 granted（true/false）";
      return null;
    case "planApproval":
    case "batchJobApproval":
      if (typeof body.approved !== "boolean") return `${kind} 交互必须传布尔 approved（true/false）`;
      return null;
    case "userQuestion": {
      const textOk = typeof body.text === "string" && body.text.trim().length > 0;
      const answersOk =
        !!body.answers &&
        typeof body.answers === "object" &&
        !Array.isArray(body.answers) &&
        Object.keys(body.answers).length > 0;
      if (!textOk && !answersOk) return "userQuestion 交互必须传非空 text 或非空对象 answers";
      return null;
    }
    case "productSelect":
    case "imageSelect":
    case "videoSelect":
      if (!Array.isArray(body.selected) && typeof body.skip !== "boolean") {
        return `${kind} 交互必须传数组 selected 或布尔 skip`;
      }
      return null;
    case "fileSelect":
      if (!Array.isArray(body.files) && typeof body.skip !== "boolean") {
        return "fileSelect 交互必须传数组 files 或布尔 skip";
      }
      return null;
    default:
      return null;
  }
}

/** 生成 chatcmpl_ 前缀的响应 id（保留原 randomUUID 去连字符格式）。 */
export function newCompletionId() {
  return `chatcmpl_${randomUUID().replace(/-/g, "")}`;
}
