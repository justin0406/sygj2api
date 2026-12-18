# 生意管家 → API（sygj2api）执行计划

## 目标
把 AgentHub（生意管家 1.0.10，Electron + Go agent-core）的对话能力提取为本地 HTTP API，
供其他 agent 调用：OpenAI 兼容 `/v1/chat/completions` + 原生直通端点。

## 重要结论（2026-11-11 静态分析，app.asar 解包于 D:\DSH\sygj-recon\ext）
- 官方 App-Control HTTP 服务在发布包里被**硬关**：
  `const appControlRuntimeManager = new AppControlRuntimeManager(async () => { return null; });`
  （out/main/index.js，bootstrap 段，`packageMode: "publish"`）
  带 `--app-control` 启动只会打日志：`[AppControl] disabled by build gate {isDev:false, packageMode:"publish"}`。
- DesktopE2EDebugServer 同样被 build gate 关死（publish 下 `enableDesktopE2E` 为 false）。
- 因此方案定为 **CDP（--remote-debugging-port）**：
  给 AgentHub.exe 加 `--remote-debugging-port=9222` 重启，用 Node 22 内置 WebSocket 连 CDP，
  在 renderer 里注入脚本，通过 preload 暴露的 `window.electronAPI.agent` 收发 agent-core JSON-RPC。

## 已确认的 renderer ↔ agent-core 契约
- preload（resources/app.asar → out/preload/index.cjs）：
  - `window.electronAPI.agent.send(method, params)` → `ipcRenderer.invoke("agent:send", method, params)`
  - `window.electronAPI.agent.start()` / `status()`
  - `window.electronAPI.agent.onNotification((method, params) => …)` ← 通道 `agent:notification`（服务端推送/流式事件）
  - `onLog` / `onRestarted` / `onProcessExit`
  - 交互应答：respondPermission / respondUserQuestion / respondProductSelect / respondImageSelect /
    respondVideoSelect / respondFileSelect / respondPlanApproval / respondBatchJobApproval / respondRemoteAction
- agent-core 方法名（renderer 实际调用，已从 assets 里确认）：
  `session.prompt`（发消息）、`session.cancel`、`session.setWorkDir`、`session.remote.resume`、
  `config.update`、`config.capture`、`cron.tasks`、`cron.toggle`、`skills.reload`、`mcp.*`、`memory.list` 等。
- 当前活动 agent 会话 sessionId：`<session-id 已脱敏>`（lastSessionId，config.json）。
- Claw Bridge（agent-core 自建 HTTP，127.0.0.1:28003，Bearer secret 日志仅打印前 8 位）：
  /claw/eval-script、/claw/get-cookie、/claw/platform-api —— 备用通道，暂不作为主路径。

## 环境事实
- AgentHub：D:\Program Files\AgentHub\AgentHub.exe，用户数据 <USERPROFILE>\.agent-hub
- 日志：~/.agent-hub/logs/app.log、agent.log（UTF-8；PowerShell 需 -Encoding UTF8）
- Node：<USERPROFILE>\AppData\Local\pi-node\current\node.exe（v22.23.3，自带全局 fetch / WebSocket）
- Python：<USERPROFILE>\AppData\Local\Programs\Python\Python314\python.exe（3.14.10）
- 本机已占端口：28003、29314、29315、31080 等；本项目用 **8787**（API）与 **9222**（CDP）

## 执行步骤（DSH 重启后按顺序）
1. 重启 AgentHub 带 CDP：
   `taskkill /F /IM AgentHub.exe` → `start "" "D:\Program Files\AgentHub\AgentHub.exe" --remote-debugging-port=9222`
   验证：`curl http://127.0.0.1:9222/json/version`
2. `node calibrate.mjs --auto`（或加 `--wait` 让用户在生意管家界面里发一条消息）
   抓取：session.prompt 的真实 params、agent:notification 的事件 method 序列与流式字段。
   输出 capture.json。
3. 依据抓包实现 `sygj2api.mjs`（纯 Node，零依赖）：
   - `GET /v1/models`
   - `POST /v1/chat/completions`（stream / 非 stream）
   - `POST /v1/agent/raw`（任意 method+params 直通，调试用）
   - `GET /healthz`（CDP 连接、当前 sessionId）
   - 本地 token 鉴权：`Authorization: Bearer <token>`，token 写 sygj2api.config.json
   - 内部：CDP 注入 `window.__sygjBridge`（记录 send 调用 + onNotification 事件，按 sessionId 聚合输出）
4. 测试：curl 发一条「介绍下你自己」，对照生意管家窗口输出。
5. 写 README + start/stop 脚本（.cmd 用 UTF-8 无 BOM + CRLF），交付给其他 agent 用。

## 注意事项 / 教训
- DSH 的 bash 执行器已两次被**重型 shell 扫描**（大范围 grep / 长 python 扫描，>60s 被 kill 留下孤儿进程）搞卡死，
  恢复只能重启 DSH。以后：只用内置 ops_grep/ops_glob/ops_inspect，不跑全树 grep；单条命令控制在 30s 内；
  长任务放后台 job。renderer assets 是 minified 巨行，grep 命中会返回整行，禁止直接 grep。
- 生意管家重启会短暂关闭当前窗口，会话记录保留；用户已同意。
- CDP 只监听 127.0.0.1，注意不要把 9222 暴露出去（拿到 CDP 等于拿到整个应用控制权）。
- 该应用登录态/网关 key 都在运行时，不需要解密 config 里的 apiKey 密文。
