// lib/cdp-mini.mjs — 零依赖迷你 CDP 客户端：连接 + target 选择 + send/evaluate。
// 消费方：tools/cdp.mjs（eval/shot）、tools/recon/calibrate.mjs、tools/recon/probe_ask.mjs、test/live-liveness.mjs。
// 原先这五处各抄一份同构实现（阶段4收敛为一份）。纯 Node 22（内置 fetch / WebSocket），不装任何 npm 包。
// 注意：这是「一次性调试工具」用的轻量客户端；server.mjs 的 CdpPage 带心跳/重连/桥安装，不在此列。

/** 拉 CDP target 列表。timeoutMs 提供时加 AbortSignal（calibrate 用 5s，其余不限）。 */
export async function listTargets(port = 9222, { host = "127.0.0.1", timeoutMs } = {}) {
  const res = await fetch(
    `http://${host}:${port}/json/list`,
    timeoutMs ? { signal: AbortSignal.timeout(timeoutMs) } : undefined
  );
  return res.json();
}

/**
 * 选生意管家页面 target。默认链（与原 cdp_eval / probe_ask 逐字一致）：
 *   chat 页正则 → 非登录页 sygj:// 前缀 → 标题含「生意管家」（matchTitle=false 可关，screenshot/liveness 旧链无此级）→ 第一个 page。
 * 给 urlMatch 时只按 URL 子串匹配（preferNotLogin=true 先试非登录页，cdp_eval 旧行为），找不到返回 undefined。
 * calibrate 的选页链不同（任意 sygj:// 页优先 + 更宽标题正则），仍保留在其文件内。
 */
export function pickSygjPage(targets, { urlMatch = "", preferNotLogin = false, matchTitle = true } = {}) {
  const pages = targets.filter((t) => t.type === "page" && t.webSocketDebuggerUrl);
  const notLogin = (t) => !/native-login|login/i.test(String(t.url));
  if (urlMatch) {
    return (
      (preferNotLogin && pages.find((t) => String(t.url).includes(urlMatch) && notLogin(t))) ||
      pages.find((t) => String(t.url).includes(urlMatch))
    );
  }
  return (
    pages.find((t) => /^sygj:\/\/sygj\.taobao\.com\/chat\//.test(String(t.url))) ||
    pages.find((t) => notLogin(t) && String(t.url).startsWith("sygj://sygj.taobao.com/")) ||
    (matchTitle && pages.find((t) => /生意管家/.test(String(t.title)))) ||
    pages[0]
  );
}

/** 迷你 CDP 连接：send（带超时）+ evaluate（awaitPromise，页面异常抛带 exceptionDetails 的 Error）。 */
export class CdpMini {
  constructor(wsUrl, { sendTimeoutMs = 30000, connectTimeoutMs = 8000, onClose = null } = {}) {
    this.wsUrl = wsUrl;
    this.sendTimeoutMs = sendTimeoutMs;
    this.connectTimeoutMs = connectTimeoutMs;
    this.onClose = onClose;
    this.ws = null;
    this.id = 0;
    this.pending = new Map();
  }

  /** 拒绝所有未决 send 并清理各自定时器（连接关闭 / 主动 close 共用）。 */
  _rejectPending(err) {
    for (const p of this.pending.values()) {
      clearTimeout(p.timer);
      p.reject(err);
    }
    this.pending.clear();
  }

  async connect() {
    const ws = new WebSocket(this.wsUrl);
    this.ws = ws;
    await new Promise((resolve, reject) => {
      let settled = false;
      const timer = setTimeout(() => {
        if (settled) return;
        settled = true;
        // 超时后必须主动关掉半开 socket，否则它会在后台挂着直到对端超时。
        try {
          ws.close();
        } catch {}
        reject(new Error("ws timeout"));
      }, this.connectTimeoutMs);
      timer.unref?.();
      ws.addEventListener(
        "open",
        () => {
          if (settled) return;
          settled = true;
          clearTimeout(timer);
          resolve();
        },
        { once: true }
      );
      ws.addEventListener(
        "error",
        () => {
          if (settled) return;
          settled = true;
          clearTimeout(timer);
          try {
            ws.close();
          } catch {}
          reject(new Error("ws error"));
        },
        { once: true }
      );
    });
    ws.addEventListener("message", (ev) => {
      let msg;
      try {
        msg = JSON.parse(String(ev.data));
      } catch {
        return;
      }
      if (msg.id && this.pending.has(msg.id)) {
        const p = this.pending.get(msg.id);
        this.pending.delete(msg.id);
        clearTimeout(p.timer);
        msg.error ? p.reject(new Error(JSON.stringify(msg.error))) : p.resolve(msg.result);
      }
    });
    // 对端关闭/连接出错：立刻拒绝所有 pending（否则调用方要白等 sendTimeoutMs）。
    const onClosed = () => {
      if (this.ws !== ws) return;
      this.ws = null;
      this._rejectPending(new Error("ws closed"));
      try {
        this.onClose?.();
      } catch {}
    };
    ws.addEventListener("close", onClosed);
    ws.addEventListener("error", onClosed);
  }

  send(method, params = {}) {
    const i = ++this.id;
    return new Promise((resolve, reject) => {
      if (!this.ws) {
        reject(new Error("ws closed"));
        return;
      }
      const timer = setTimeout(() => {
        if (this.pending.has(i)) {
          this.pending.delete(i);
          reject(new Error("timeout: " + method));
        }
      }, this.sendTimeoutMs);
      timer.unref?.();
      this.pending.set(i, { resolve, reject, timer });
      try {
        this.ws.send(JSON.stringify({ id: i, method, params }));
      } catch (e) {
        clearTimeout(timer);
        this.pending.delete(i);
        reject(new Error("ws send failed: " + (e?.message || e)));
      }
    });
  }

  /** 在页面主世界执行表达式（returnByValue + awaitPromise + userGesture），返回 JSON 化结果。 */
  async evaluate(expression) {
    const r = await this.send("Runtime.evaluate", {
      expression,
      returnByValue: true,
      awaitPromise: true,
      userGesture: true,
    });
    if (r.exceptionDetails) {
      const err = new Error(
        String(r.exceptionDetails.exception?.description || r.exceptionDetails.text || "page exception")
      );
      err.exceptionDetails = r.exceptionDetails;
      throw err;
    }
    return r.result?.value;
  }

  close() {
    const ws = this.ws;
    if (!ws) return;
    this.ws = null;
    try {
      ws.close();
    } catch {}
    this._rejectPending(new Error("ws closed"));
    try {
      this.onClose?.();
    } catch {}
  }
}
