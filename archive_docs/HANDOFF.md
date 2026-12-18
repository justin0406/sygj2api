# 生意管家 → API 提取 · 交接说明

> 目的：DSH 重启后，任何 agent 读这份文档即可接着干。
> 用户诉求（原文）：参考其他 xx2api 的 GitHub 仓库，把当前运行中的「生意管家」提取出 API 供其他 agent 使用。

## 1. 已确认事实（静态侦察，无需重做）

### 目标程序
- 生意管家 = **AgentHub 1.0.10**，Electron 桌面程序，安装在 `D:\Program Files\AgentHub`。
- 主进程：`AgentHub.exe`（Electron）；同目录 `resources\agent-hub.exe` 是 Go 写的 agent-core（以 stdio JSON-RPC 与主进程通信，外部进程无法直接接入）。
- 用户数据：`<USERPROFILE>\.agent-hub`，当前账号 hash `<redacted>`（`<店铺名已脱敏>`，userId `<redacted>`），当前会话 `<session-id 已脱敏>`。
- LLM/A2A 网关：`https://next-gateway.taobao.com/v1`（provider=platform，model=advanced，apiKey 在配置里是密文，不掌握明文）。

### 现在已经在跑的本地控制面
- **Claw Bridge**：`http://127.0.0.1:28003`（Go 服务，日志只打印 secret 前 8 位（已脱敏），完整值只在 agent-core 进程环境变量 `CLAW_BRIDGE_SECRET` 里）。
  - 路由只有 `/claw/*`（GET / 返回 Go 默认 `404 page not found`）：
    - `POST /claw/eval-script`：在生意管家内嵌浏览器执行商家 JS（scene 默认 taobao）
    - `POST /claw/get-cookie`：取登录态 Cookie（含 httpOnly）
    - `POST /claw/platform-api`：素材/文件上传等平台接口
  - 鉴权头 `Authorization: Bearer <CLAW_BRIDGE_SECRET>`。
- ATP runtime：`127.0.0.1:29314 / 29315`（404 返回 `{"errCode":"ATP_ROUTE_NOT_FOUND"}`），供技能调用 ATP 工具。

### 需要重启才能启用的控制面（重点方案）
- **App-Control 本地 HTTP 服务**（最像 xx2api 的入口，能直接把自然语言任务交给生意管家 Agent 执行并拿回结果）：
  - 启用条件（`D:\DSH\sygj-recon\ext\out\main\index.js:2485`）：
    ```js
    return hasProcessArg("--app-control") || hasProcessArg("--regression-control") || isTruthyBuildFlag(env.AGENT_HUB_REGRESSION_CONTROL);
    ```
  - 客户端契约（同文件 `index.js:15911-16180`，class `AppControlRuntimeManager`）：
    - `GET /v1/workers?...`
    - `POST /v1/window/new-task`
    - `POST /v1/cases/run` → 返回 operation `{sessionId, outputText, status}`（status 可能为 `timeout`）
    - `GET /v1/operations/{id}`、`GET /v1/operations/{id}/{suffix}`
    - 鉴权函数 `getQualityGateEvidenceAuthorization(controlUrl)`（重启后需要从 asar 里抠出其 header 格式）
  - 当前实例没开（app.log 只有 `[App] appControlServer.stop dispatched {"reason":"app-before-quit"}`，没有 started/监听日志）。
- **CDP 注入方案（备选）**：preload 暴露 `window.electronAPI.agent.send(method, params)` → IPC `agent:send` → 主进程 → agent-core JSON-RPC；事件 `agent:notification`（`onNotification`）。渲染层实测调用过 `agent.send("config.update", …)`、`agent.send("cron.tasks", …)`，即任意 JSON-RPC 方法可透传。需启动参数 `--remote-debugging-port=9222` 才有 CDP。

### 侦察物料（已落盘）
- `D:\DSH\sygj-recon\asar.py`：自写 asar 解析器（子命令 `ls / find <substr> / cat <path> / extract <outdir> [substr] / dumpmeta`）。
- `D:\DSH\sygj-recon\ext\out\`：已导出 391 个包内文件（`main/index.js` 1MB、`preload/index.cjs`、`renderer/assets/*`）。
- 参考的 xx2api 同类项目通用形态（GitHub 调研）：本地 HTTP 服务 + `POST /v1/chat/completions`（JSON/SSE 双模）+ 复用原程序登录态 + 单文件/Docker 部署。

## 2. 推荐交付形态（MVP）

`sy gj2api`：单文件本地服务，默认 `127.0.0.1:8787`，只监听本机：
1. `POST /v1/chat/completions`（OpenAI 兼容，SSE 流式）→ 转成 App-Control 的「新建任务/case → 轮询 operation → 输出」；
2. `GET /v1/models`（假模型名，如 `agenthub`）；
3. 可选原生透传：`POST /claw/eval-script`、`/claw/get-cookie`、`/claw/platform-api`（需要 claw secret）；
4. 本地 token 鉴权（自定义 header），启动脚本 + curl / OpenAI SDK 调用示例 + 自测脚本。

## 3. 当前阻塞（必须先解决）

- **DSH 的 bash 执行通道完全卡死**：任何 ops_bash 调用（`echo`、`cmd /c echo`、后台 job、不同 workdir、子 agent 内）都超时且无任何输出；文件类工具（读/写/搜索）正常。已 kill 全部残留 bash job，无效。判断是宿主 shell 进程/spawn 链路卡死。
- **处理办法**：用户重启 DSH 客户端（会话记录会保留，重开后本会话继续说「继续」）。
- App-Control 需要重启生意管家（加 `--app-control`）；如果用户正在用生意管家，先征得同意。

## 4. 重启后的执行步骤

1. 验证 shell：`echo ok`、`python -V`。
2. 抠 App-Control 服务端契约：
   ```bash
   python D:\DSH\sygj-recon\asar.py find app-control
   python D:\DSH\sygj-recon\asar.py find appControl
   grep -o -E ".{200}/v1/cases/run.{600}" D:\DSH\sygj-recon\ext\out\main\index.js | head
   grep -o -E ".{100}getQualityGateEvidenceAuthorization.{300}" D:\DSH\sygj-recon\ext\out\main\index.js | head
   ```
   重点确认：监听端口来源、鉴权 header、`/v1/cases/run` 请求体字段、operation 状态字段、`/v1/operations/{id}/{suffix}` 允许的 suffix。
3. 重启生意管家并开控制面（先退出当前实例，必要时 `taskkill /IM AgentHub.exe /F`）：
   ```bat
   cd /d "D:\Program Files\AgentHub"
   start "" AgentHub.exe --app-control --remote-debugging-port=9222
   ```
   然后在 `%USERPROFILE%\.agent-hub\logs\app.log`、`agent.log` 里找监听端口/controlUrl/鉴权 token 的落盘位置（也可能写在 userData 的 runtime 文件里）。
4. 用 Python/curl 打通：`GET /v1/workers` → `POST /v1/window/new-task` → `POST /v1/cases/run`（例如「查一下店铺近7天支付金额」）→ 轮询 `/v1/operations/{id}` 拿到 outputText。
5. 按第 2 节实现 `sy gj2api` 并做端到端自测（OpenAI 兼容接口 + 流式）。
6. 如果 App-Control 路线走不通：改用 CDP 注入 `window.electronAPI.agent.send`（需要知道 chat 的 JSON-RPC 方法名与通知结构），或退化为纯 Claw Bridge 包装。

## 5. 注意事项 / 教训

- 当前生意管家实例是用户正在使用的：不要在主窗口里乱点，Claw Bridge 的 eval-script 只读或取数优先。
- `ops_grep` 打到 minified 单行 JS 会整行返回（几十 KB），浪费上下文；用精确短模式 + `grep -o -E` 或先 `ops_inspect_local_file`。
- `<USERPROFILE>\.agent-hub\logs\*.log` 是 UTF-8，PowerShell 读取要 `-Encoding UTF8`。
