// lib/cdp-page.mjs — CDP 连接层（从 server.mjs 拆出；零依赖：只用 Node 内置 fetch / WebSocket）。
// 负责：选页、连接、页面桥安装/校验、prompt/cancel/交互应答、模型目录与默认 workDir 读取、心跳探活。
export class CdpPage {
  constructor(options = {}) {
    const opt = options || {};
    this.cdpHost = opt.cdpHost || "127.0.0.1";
    this.cdpPort = opt.cdpPort || 9222;
    this.heartbeatMs = opt.heartbeatMs !== undefined ? opt.heartbeatMs : 30000;
    this.heartbeatMaxFails = opt.heartbeatMaxFails !== undefined ? opt.heartbeatMaxFails : 2;
    this.bridgeVersion = String(opt.bridgeVersion ?? "4");
    this.log = typeof opt.log === "function" ? opt.log : () => {};
    this.dbg = typeof opt.dbg === "function" ? opt.dbg : () => {};
    this.ws = null;
    this.connected = false;
    this.target = null;
    this.nextId = 1;
    this.pending = new Map();
    this.connecting = null;
    this.onBinding = null;
    this.onNotify = null;
    // 桥已在本连接上验证过的稳态标记：避免每个请求都做 2 次串行 CDP evaluate 探测。
    // 连接断开 / 页面导航 / 主动重连时失效。
    this.bridgeVerified = false;
    this.heartbeatTimer = null;
    this.heartbeatFails = 0;
    // 连接永久断开（非主动重连）时的回调：用于及时终结在途轮次，而不是等 300s 静默超时。
    this.onDisconnect = null;
  }

  /** 启动定时探活：检测半开连接，连续失败才断开让下次请求重连。进程生命周期内只启动一次。 */
  startHeartbeat() {
    if (!this.heartbeatMs || this.heartbeatTimer) return;
    let inFlight = false;
    this.heartbeatTimer = setInterval(async () => {
      if (!this.connected || !this.ws || inFlight) return;
      inFlight = true;
      try {
        await this.evaluate("1", 5000);
        this.heartbeatFails = 0;
      } catch (e) {
        if (!this.connected) return;
        this.heartbeatFails++;
        if (this.heartbeatFails < this.heartbeatMaxFails) {
          this.dbg(`CDP 心跳失败（第 ${this.heartbeatFails} 次，继续观察）:`, e.message);
          return;
        }
        this.dbg("CDP 心跳连续失败，断开重连:", e.message);
        this.dropConnection("CDP 心跳失败，连接已断开");
      } finally {
        inFlight = false;
      }
    }, this.heartbeatMs);
    this.heartbeatTimer.unref?.();
  }

  /**
   * 主动丢弃当前连接：关闭 socket、拒绝 pending、清理桥标记，并（可选）通知上层终结在途轮次。
   * 不自动重连——下一次请求的 ensure() 会重建。
   * notify=false 用于“主动重连重装桥”这种还没有在途轮次的场景。
   */
  dropConnection(reason, { notify = true } = {}) {
    const ws = this.ws;
    this.connected = false;
    this.bridgeVerified = false;
    this.heartbeatFails = 0;
    this.ws = null;
    try {
      ws?.close();
    } catch {}
    this._failAll(new Error(reason));
    if (!notify) return;
    try {
      this.onDisconnect?.(reason);
    } catch (e) {
      this.dbg("onDisconnect 处理异常:", e.message);
    }
  }


  async findTarget() {
    let list;
    try {
      const res = await fetch(`http://${this.cdpHost}:${this.cdpPort}/json/list`, { signal: AbortSignal.timeout(4000) });
      list = await res.json();
    } catch {
      throw Object.assign(
        new Error(`连不上 CDP ${this.cdpHost}:${this.cdpPort}：生意管家可能没在运行，或启动时没带 --remote-debugging-port。`),
        { statusCode: 503 }
      );
    }
    const pages = list.filter((t) => t.type === "page" && t.webSocketDebuggerUrl);
    const isLogin = (t) => /native-login|login/i.test(String(t.url));
    // 优先取已进入会话的聊天页（/chat/<id>），其次是主页面；登录页只是 MTOP 登录/刷新用的，
    // 不能拿它当执行目标（原生登录窗口开着时它也是 sygj:// 页面）。
    return (
      pages.find((t) => /^sygj:\/\/sygj\.taobao\.com\/chat\//.test(String(t.url))) ||
      pages.find((t) => !isLogin(t) && String(t.url).startsWith("sygj://sygj.taobao.com/")) ||
      null
    );
  }

  async ensure() {
    if (this.connected) return this;
    if (this.connecting) return this.connecting;
    this.connecting = this._connect().finally(() => (this.connecting = null));
    return this.connecting;
  }

  async _connect() {
    const target = await this.findTarget();
    if (!target) {
      throw new Error(
        `未找到生意管家页面（CDP ${this.cdpHost}:${this.cdpPort}）。请先带 --remote-debugging-port=${this.cdpPort} 启动生意管家。`
      );
    }
    const ws = await new Promise((resolve, reject) => {
      const socket = new WebSocket(target.webSocketDebuggerUrl);
      const timer = setTimeout(() => {
        try { socket.close(); } catch {}
        reject(new Error("CDP WebSocket 连接超时"));
      }, 8000);
      socket.addEventListener("open", () => {
        clearTimeout(timer);
        resolve(socket);
      });
      socket.addEventListener("error", () => {
        clearTimeout(timer);
        reject(new Error("CDP WebSocket 连接失败"));
      });
      socket.addEventListener("message", (ev) => this._onMessage(ev, socket));
      // 旧连接的 close/迟到消息可能晚于新连接建立才到达（ensureBridge 主动重连时必然遇到），
      // 必须用连接身份守卫，否则陈旧事件会清掉新连接的 connected/ws 并误杀在途调用。
      socket.addEventListener("close", () => {
        if (this.ws && this.ws !== socket) return;
        this.connected = false;
        this.bridgeVerified = false;
        this.ws = null;
        this._failAll(new Error("CDP 连接已断开（生意管家可能已关闭或页面刷新）"));
        try {
          this.onDisconnect?.("CDP 连接已断开");
        } catch (e) {
          this.dbg("onDisconnect 处理异常:", e.message);
        }
      });
    });
    this.ws = ws;
    this.target = target;
    this.connected = true;
    this.heartbeatFails = 0;
    // 初始化失败必须回滚，否则 connected=true 会让 ensure() 永久短路，只能靠偶发失败自愈。
    try {
      await this.send("Runtime.enable");
      // 同一页面重复 addBinding 会报 "Binding already exists"（重连时会遇到），只忽略这一种。
      await this.send("Runtime.addBinding", { name: "__sygjBridge" }).catch((e) => {
        if (!/already exists/i.test(e.message)) throw e;
        this.dbg("addBinding:", e.message);
      });
      const installed = await this._installBridge();
      // 只有真正装好桥才算 verified；登录页返回 no-agent-api 时必须保持 false，
      // 否则 /health 会谎报健康、ensureBridge 也会永久跳过重装探测。
      this.bridgeVerified = installed === "already" || installed === "installed" || installed === "reinstalled";
    } catch (e) {
      this.connected = false;
      this.bridgeVerified = false;
      this.ws = null;
      try { ws.close(); } catch {}
      this._failAll(e);
      throw e;
    }
    this.log(`CDP 已连接: ${target.url}`);
    return this;
  }

  _onMessage(ev, ws) {
    // 迟到消息可能来自已被替换的旧连接（ensureBridge 重连时），忽略以免误伤新连接状态。
    if (ws && this.ws && this.ws !== ws) return;
    let msg;
    try {
      msg = JSON.parse(String(ev.data));
    } catch {
      return;
    }
    if (msg.id && this.pending.has(msg.id)) {
      const p = this.pending.get(msg.id);
      this.pending.delete(msg.id);
      msg.error ? p.reject(new Error(`CDP ${msg.error.code}: ${msg.error.message}`)) : p.resolve(msg.result);
      return;
    }
    if (msg.method === "Runtime.bindingCalled" && msg.params?.name === "__sygjBridge") {
      try {
        const data = JSON.parse(msg.params.payload);
        this.onBinding?.(data);
      } catch (e) {
        this.dbg("binding parse fail", e.message);
      }
      return;
    }
    if (msg.method === "Runtime.executionContextsCleared" || msg.method === "Inspector.detached") {
      // 页面刷新/导航：旧 socket 已完成使命。不关闭会一直泄漏到对端超时，
      // 且 pending 里的调用只能各自等 20~30s 慢失败。
      if (this.ws === ws || !ws) {
        this.dropConnection("页面已刷新，CDP 执行上下文已清除");
      }
      return;
    }
    if (msg.method === "Runtime.exceptionThrown") {
      this.dbg("page exception", JSON.stringify(msg.params?.exceptionDetails?.text || "").slice(0, 200));
    }
  }

  _failAll(err) {
    for (const [, p] of this.pending) p.reject(err);
    this.pending.clear();
  }

  send(method, params = {}, timeoutMs = 20000) {
    if (!this.ws || !this.connected) return Promise.reject(new Error("CDP 未连接"));
    const id = this.nextId++;
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        if (this.pending.delete(id)) reject(new Error(`CDP 调用超时: ${method}`));
      }, timeoutMs);
      this.pending.set(id, {
        resolve: (v) => { clearTimeout(timer); resolve(v); },
        reject: (e) => { clearTimeout(timer); reject(e); },
      });
      try {
        this.ws.send(JSON.stringify({ id, method, params }));
      } catch (e) {
        // 同步抛错时必须立即清 pending，否则要等满 timeout 才释放。
        this.pending.delete(id);
        clearTimeout(timer);
        reject(new Error(`CDP 发送失败: ${e.message}`));
      }
    });
  }

  /** 在页面主世界执行表达式（awaitPromise），返回 JSON 化结果。 */
  async evaluate(expression, timeoutMs = 20000) {
    const r = await this.send(
      "Runtime.evaluate",
      { expression, returnByValue: true, awaitPromise: true, userGesture: true },
      timeoutMs
    );
    if (r.exceptionDetails) {
      const desc = r.exceptionDetails.exception?.description || r.exceptionDetails.text || "页面脚本异常";
      throw new Error(String(desc).split("\n")[0]);
    }
    return r.result?.value;
  }

  /** 安装页面侧桥：转发关心的 notification 到 Node 侧。 */
  async _installBridge() {
    const expr = `(() => {
      const WANTED = new Set([
        "update.sessionStart","update.sessionEnd","update.messageChunk","update.tokenUsage",
        "update.sessionTitle","update.followUpQuestions","update.runnerLifecycle",
        "update.thoughtChunk","update.processingStatus","update.contextUsage","update.llmAttempt",
        "update.toolCall","update.toolCallGenerating","update.toolCallResult",
        "update.permissionRequest","update.permissionReview","update.permissionSettled",
        "update.userQuestion","update.userQuestionTimeout","update.skillPermissionBlock",
        "update.productSelectRequest","update.imageSelectRequest","update.videoSelectRequest",
        "update.fileSelectRequest","update.planApprovalRequest","update.batchJobApprovalRequest",
        "update.error","update.runError","update.agentError","update.sessionError",
        "update.messageArtifactsReady"
      ]);
      // 只用于“上游还活着”的判定，不转发完整 payload（span 里可能带完整提示词/输出）。
      const LIVENESS = new Set(["update.traceSpan","update.performanceMetric","update.performanceReceipt"]);
      const BRIDGE_VERSION = ${JSON.stringify(this.bridgeVersion)};
      if (!window.electronAPI || !window.electronAPI.agent) return "no-agent-api";
      // binding 还没就绪时安装回调会静默失效（事件全丢、只能等超时），必须显式失败。
      if (typeof window.__sygjBridge !== "function") return "no-binding";
      // 版本一致才算已装好；旧版桥（如缺兜底正则、丢 request.userQuestion）必须重装。
      if (window.__sygjBridgeInstalled && window.__sygjBridgeVersion === BRIDGE_VERSION) return "already";
      const stale = !!window.__sygjBridgeInstalled;
      // 先摘掉旧监听，避免新旧桥叠加导致 WANTED 内事件被重复转发。
      try { window.__sygjBridgeOff && window.__sygjBridgeOff(); } catch (e) {}
      window.__sygjBridgeOff = window.electronAPI.agent.onNotification(function (method, params) {
        try {
          const name = String(method);
          // 活性事件只报“收到”，不序列化整个 span。
          if (LIVENESS.has(name)) {
            window.__sygjBridge(JSON.stringify({ m: name, liveness: true, p: JSON.stringify({
              sessionId: params && params.sessionId || "",
              traceId: params && params.traceId || ""
            }) }));
            return;
          }
          // 兜底正则要前缀无关：实测提问走 request.userQuestion（非 update.userQuestion），
          // 权限走 request.permission/permissionReview，选择类走 request.*Select*。仅靠 WANTED 精确名会漏。
          if (!WANTED.has(name) && !/interaction|permission|approval|userQuestion|select|error/i.test(name)) return;
          window.__sygjBridge(JSON.stringify({ m: name, p: typeof params === "string" ? params : JSON.stringify(params) }));
        } catch (e) {}
      });
      // 订阅成功后才置位，避免登录页（electronAPI 未就绪）被误判为已安装。
      window.__sygjBridgeVersion = BRIDGE_VERSION;
      window.__sygjBridgeInstalled = true;
      return stale ? "reinstalled" : "installed";
    })()`;
    const r = await this.evaluate(expr);
    this.dbg("bridge:", r);
    return r;
  }

  async ensureBridge() {
    await this.ensure();
    // 稳态短路：本连接上已验证过桥且仍连接，直接返回，省去每请求 2 次串行 evaluate。
    // 页面刷新/导航会发 executionContextsCleared 清标记，主动重连路径也会清，故短路是安全的。
    if (this.bridgeVerified) return;
    // 页面可能刷新/导航丢失桥，或残留旧版桥（版本不符）；每次发送前做一次幂等检查。
    const ok = await this.evaluate(
      `window.__sygjBridgeInstalled === true && window.__sygjBridgeVersion === ${JSON.stringify(this.bridgeVersion)} && !!window.electronAPI?.agent?.send`
    );
    if (ok) {
      this.bridgeVerified = true;
      return;
    }
    // binding 与订阅接口还在，只需重装 JS 桥（旧版/过滤规则变更），无需拆 CDP 连接。
    const canReinstall = await this
      .evaluate("typeof window.__sygjBridge === 'function' && !!window.electronAPI?.agent?.onNotification")
      .catch(() => false);
    if (canReinstall) {
      const r = await this._installBridge();
      this.dbg("bridge reinstall:", r);
      if (r === "already" || r === "installed" || r === "reinstalled") {
        this.bridgeVerified = true;
        return;
      }
      // no-binding：页面里的 __sygjBridge 还在但 CDP binding 丢了，只能拆连接重装。
    }
    // 真丢了（页面刷新/导航）就重连重装（重连会重新 addBinding + 安装桥）。
    // 此时还没有在途轮次（ensureBridge 在 prompt 之前），不必惊动 onDisconnect。
    this.bridgeVerified = false;
    this.dropConnection("桥丢失，主动重连", { notify: false });
    await this.ensure();
    const installed = await this.evaluate(
      `window.__sygjBridgeInstalled === true && window.__sygjBridgeVersion === ${JSON.stringify(this.bridgeVersion)}`
    );
    if (!installed) {
      throw Object.assign(
        new Error(
          `生意管家页面尚未就绪（${this.target?.url || "unknown"}）：window.electronAPI.agent 不可用，可能还停在登录页。`
        ),
        { statusCode: 503 }
      );
    }
    this.bridgeVerified = true;
  }

  /**
   * 发送一轮 prompt。
   * traceId 是跨轮隔离的关键：renderer 真实调用也带 traceId，本网关用它给每轮打上代次，
   * 从而能丢弃旧轮迟到的事件（同 session 复用时的串文根因）。
   */
  async prompt(sessionId, content, history, workDir, traceId) {
    const params = { sessionId, content, plainQuery: content };
    if (traceId) params.traceId = traceId;
    if (Array.isArray(history) && history.length) params.history = history;
    // 不传 workDir 时生意管家的 bash/文件类工具会直接报「工作目录未设置」。
    if (typeof workDir === "string" && workDir.trim()) params.workDir = workDir.trim();
    const payload = JSON.stringify(params);
    const expr = `window.electronAPI.agent.send("session.prompt", ${payload}).then(
      (r) => JSON.stringify({ ok: true, result: r }),
      (e) => JSON.stringify({ ok: false, error: String((e && e.message) || e) })
    )`;
    const raw = await this.evaluate(expr, 30000);
    let out;
    try {
      out = JSON.parse(raw);
    } catch {
      throw new Error(`session.prompt 返回无法解析: ${String(raw).slice(0, 200)}`);
    }
    if (!out.ok) throw new Error(out.error || "session.prompt 被拒绝");
    return out.result;
  }

  /** 取消上游本轮（超时/客户端断开时用，避免生意管家继续空跑）。 */
  async cancel(sessionId, reason = "api_cancel", actor = "api") {
    const payload = JSON.stringify({ sessionId, reason, actor });
    const expr = `window.electronAPI.agent.send("session.cancel", ${payload}).then(
      () => "ok",
      (e) => "err:" + String((e && e.message) || e)
    )`;
    return this.evaluate(expr, 15000).catch((e) => `err:${e.message}`);
  }

  /** 读生意管家的全局工作目录（config.get().workDir），带 60s 缓存。 */
  async getDefaultWorkDir() {
    const now = Date.now();
    if (this._workDirCache && now - this._workDirCache.at < 60000) return this._workDirCache.value;
    let value = "";
    try {
      value = await this.evaluate(
        `window.electronAPI.config.get().then(
          (c) => (c && typeof c.workDir === "string" ? c.workDir : ""),
          () => ""
        )`,
        8000
      );
    } catch (e) {
      this.dbg("读取 workDir 失败:", e.message);
    }
    value = typeof value === "string" ? value.trim() : "";
    this._workDirCache = { at: now, value };
    return value;
  }

  /**
   * 读生意管家的真实模型目录（云端下发，含展示名/分组/上下文窗口），带 5 分钟缓存。
   * 来源：mtop.taobao.next.gateway.model.config.get（renderer 的 mtop 通道带登录态）。
   * routes = 用户可选模型；internalRoutes = 内部辅助/审批模型（不对外展示）。
   */
  async getModelCatalog() {
    const now = Date.now();
    // 成功结果缓存 5 分钟；失败只做 5 秒退避——否则启动瞬间 CDP 还没连上时的一次失败
    // 会把 null 缓存住，之后 5 分钟都只能返回兜底表。
    if (this._catalogCache && now - this._catalogCache.at < (this._catalogCache.value ? 300000 : 5000)) {
      return this._catalogCache.value;
    }
    let catalog = null;
    try {
      const raw = await this.evaluate(
        `window.electronAPI.mtop.request({
          api: "mtop.taobao.next.gateway.model.config.get",
          data: {}, v: "1.0", type: "GET", timeout: 15000
        }).then(
          (r) => JSON.stringify(r),
          (e) => JSON.stringify({ error: String((e && e.message) || e) })
        )`,
        20000
      );
      const parsed = typeof raw === "string" ? JSON.parse(raw) : raw;
      const result = parsed?.data?.data?.result || parsed?.result || null;
      if (result && Array.isArray(result.routes)) {
        const mapModel = (m) => ({
          id: m.id,
          displayName: m.displayName || m.name || m.id,
          description: m.description || null,
          contextWindow: m.contextWindow ?? null,
          maxTokens: m.defaultParams?.maxTokens ?? null,
          fallbackModel: m.fallbackModel ?? null,
          sortOrder: m.sortOrder ?? null,
          // 计费倍率：越高越贵（flagship=2.4 是目前最高的）
          creditMultiplier: m.creditMultiplier ?? null,
          badgeText: m.badgeText || null,
          badgeColor: m.badgeColor || null,
          // 平台内部抽象 id → 历史/别名 id（如 flagship ← glm-5.3/glm-5/glm-5.1，extreme）
          legacyBindingIds: Array.isArray(m.legacyBindingIds) ? m.legacyBindingIds : [],
          selectionAliasIds: Array.isArray(m.selectionAliasIds) ? m.selectionAliasIds : [],
          enabled: m.enabled ?? null,
        });
        const mapGroup = (g) => ({
          group: g.displayName || g.modelPattern || "",
          pattern: g.modelPattern || null,
          internal: false,
          models: (g.models || []).map(mapModel),
        });
        const internal = (result.internalRoutes || []).map((g) => ({ ...mapGroup(g), internal: true }));
        catalog = {
          defaultModelId: result.defaultModelId || null,
          groups: [...internal, ...(result.routes || []).map(mapGroup)].filter((g) => g.models.length > 0),
          fetchedAt: new Date().toISOString(),
        };
      } else if (parsed?.error) {
        this.dbg("模型目录接口报错:", parsed.error);
      }
    } catch (e) {
      this.dbg("读取模型目录失败:", e.message);
    }
    this._catalogCache = { at: now, value: catalog };
    return catalog;
  }

  /** 按交互类型分派应答。签名来自 preload（agent.respond*）。 */
  async respondInteraction(kind, requestId, payload = {}, ctx = {}) {
    const S = JSON.stringify;
    const sid = ctx.sessionId ? `, ${S(ctx.sessionId)}` : "";
    const sandbox = ctx.sandboxId ? S(ctx.sandboxId) : "undefined";
    const agentCode = ctx.agentCode ? S(ctx.agentCode) : "undefined";
    // 注意：这里必须内联【JS 字面量】而不是 JSON 字符串。
    // 上游 preload 签名是 respondUserQuestion(requestId, answers: object, ...)，
    // 主进程还对 answers 做 Object.keys()；传字符串会让回答静默失效。
    const asLiteral = (v) => JSON.stringify(v);
    const bool = (v) => (v === true ? "true" : "false");
    let expr;
    switch (kind) {
      case "permission":
        expr = `window.electronAPI.agent.respondPermission(${S(requestId)}, ${bool(payload.granted)}${ctx.sessionId ? ", undefined, undefined, " + S(ctx.sessionId) : ""})`;
        break;
      case "userQuestion": {
        // answers 形如 { "问题文本": "回答" }；传 text 时包装成单问题对象。
        const answers = payload.answers && typeof payload.answers === "object" && !Array.isArray(payload.answers)
          ? payload.answers
          : { [String(payload.questionKey || "question")]: String(payload.text ?? "") };
        expr = `window.electronAPI.agent.respondUserQuestion(${S(requestId)}, ${asLiteral(answers)}, ${sandbox}, [], ${agentCode}${ctx.sessionId ? ", " + S(ctx.sessionId) : ""})`;
        break;
      }
      case "productSelect":
      case "imageSelect":
      case "videoSelect": {
        const fn = { productSelect: "respondProductSelect", imageSelect: "respondImageSelect", videoSelect: "respondVideoSelect" }[kind];
        const selected = Array.isArray(payload.selected) ? payload.selected : [];
        expr = `window.electronAPI.agent.${fn}(${S(requestId)}, ${asLiteral(selected)}, ${bool(payload.skip)}, ${sandbox}, ${agentCode})`;
        break;
      }
      case "fileSelect": {
        const files = Array.isArray(payload.files) ? payload.files : [];
        expr = `window.electronAPI.agent.respondFileSelect(${S(requestId)}, ${asLiteral(files)}, ${bool(payload.skip)}, ${sandbox}, ${agentCode}${ctx.sessionId ? ", " + S(ctx.sessionId) : ""})`;
        break;
      }
      case "planApproval":
        expr = `window.electronAPI.agent.respondPlanApproval(${S(requestId)}, ${bool(payload.approved)}, ${S(String(payload.feedback ?? ""))}${ctx.sessionId ? ", " + S(ctx.sessionId) : ""})`;
        break;
      case "batchJobApproval":
        expr = `window.electronAPI.agent.respondBatchJobApproval(${S(requestId)}, ${bool(payload.approved)}${ctx.sessionId ? ", " + S(ctx.sessionId) : ""})`;
        break;
      default:
        return `err:unknown interaction kind: ${kind}`;
    }
    // respondPermission 等会以 {success:false} 这种「resolved 但被拒」的形状返回（如 requestId 已失效），
    // 必须识别为失败，否则调用方拿到假成功、轮次依旧卡住。
    return this.evaluate(
      `${expr}.then(
        (r) => (r && typeof r === "object" && r.success === false) ? "err:rejected_by_agent_core: " + JSON.stringify(r) : "ok",
        (e) => "err:" + String((e && e.message) || e)
      )`,
      15000
    ).catch((e) => `err:${e.message}`);
  }

  status() {
    return {
      connected: this.connected,
      page: this.target ? { url: this.target.url, title: this.target.title } : null,
    };
  }
}
