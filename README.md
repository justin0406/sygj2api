# sygj2api —— 生意管家 API 网关

把本机正在运行的「生意管家」（AgentHub 1.0.10，Electron + Go agent-core）提取成**本地 HTTP API**，
形态参考 GitHub 上 `*2api` 系列项目（复用原程序登录态，对外暴露 OpenAI 兼容接口）。

- 服务地址：`http://127.0.0.1:8787`
- 兼容端点：`POST /v1/chat/completions`（JSON + SSE 流式）、`GET /v1/models`
- 原生端点：`POST /sygj/prompt`、`GET /sygj/health`、`GET /sygj/status`（需鉴权）、`GET /sygj/targets`
- 零依赖：只要求 Node 22（内置 `http` / `fetch` / `WebSocket`），不装任何 npm 包

## 原理（一句话）

生意管家的渲染进程暴露了 `window.electronAPI.agent.send(method, params)`，它就是通往 Go agent-core 的
JSON-RPC 通道（`session.prompt`、`config.update`、`cron.*`、`memory.*` ……）。
本网关用 Chrome DevTools Protocol（CDP）连上 `sygj://` 页面：

1. 在页面主世界执行 `window.electronAPI.agent.send("session.prompt", {sessionId, content, plainQuery})` 发起对话；
2. 通过 `window.electronAPI.agent.onNotification(...)` 订阅 `update.sessionStart / messageChunk / tokenUsage / sessionEnd` 流式事件；
3. 把事件翻译成 OpenAI 的 `/v1/chat/completions`（流式为 SSE），完成一次请求。

所以**不触碰**账号密码、Cookie、云网关 apiKey，完全复用生意管家当前的登录态、技能、A2A 与工具链。

## 前置条件

1. 生意管家已在运行，且**带 CDP 参数**启动（否则本服务连不上，`/health` 返回 503）：

   ```bat
   start-agent-hub.cmd
   ```

   等价命令：

   ```bat
   "D:\Program Files\AgentHub\AgentHub.exe" --remote-debugging-port=9222
   ```

   > 注意：从 DSH 的 shell 里启动时要先清掉 `ELECTRON_RUN_AS_NODE=1`，否则 Electron 会以 Node 模式启动并报
   > `bad option: --remote-debugging-port=9222`。直接双击 .cmd 不受影响。

2. Node 22 可用（本机：`<USERPROFILE>\AppData\Local\pi-node\current\node.exe`）。

## 启动 / 停止

> ⚠️ **无人值守警示（脚本默认 ≠ 服务默认）**：`start-sygj2api.cmd`（以及调用它的 `start-gateway.cmd`）
> 默认注入 `--auto-approve`（**自动批准全部权限请求**）并设置
> `SYGJ_AUTO_ANSWER="Continue with your best judgment."`（**自动应答上游提问**），面向无人值守自动化。
> `server.mjs` 本身两者**默认关**（见下文配置表），只有这两个启动脚本会打开。
> **关闭方法**：改用下面的手动启动（不带 `--auto-approve`、不设 `SYGJ_AUTO_ANSWER`）；
> 或编辑 `start-sygj2api.cmd`，删除标记 `[AUTO-1/2]` 的 `set "SYGJ_AUTO_ANSWER=..."` 行，
> 并从标记 `[AUTO-2/2]` 的 `ArgumentList` 中移除 `'--auto-approve'`。
> 运行后可用 `GET /sygj/status` 的 `auto_approve` 字段核实实际状态（设了 `SYGJ_API_TOKEN` 需带鉴权头）。

```bat
start-sygj2api.cmd
```

或手动（**不带自动批权限/自动应答**，交互走 408 + `/sygj/respond` 人工应答）：

```bat
cd /d "D:\AI Projects\sygj2api"
node server.mjs --port 8787
```

停止：`stop-sygj2api.cmd`（读取启动时写入的 `server.pid`，只杀本服务进程，**不要**用
`Get-Process node | Stop-Process -Force` 那样会杀掉全机所有 node 进程）。
前台跑时按 `Ctrl+C` 会**先取消在途轮次的上下游**再退出（日志会写「已取消上游 <session>」），
避免生意管家窗口里留下一个跑不完的会话；`stop-sygj2api.cmd` 走的是强杀，不会触发该清理。
查看日志：`server.log`（stdout）、`server.err.log`（stderr）。

> 不要用 DSH 的后台 job 启动本服务（会占住 shell 管道）。用上面的 detached 方式。

## API

### GET /v1/models

返回生意管家的**真实模型目录**（云端拉取，缓存 5 分钟；拉不到时退回内置兜底表）：

```json
{"object":"list","data":[
  {"id":"balanced","description":"均衡（通义千问）","owned_by":"sygj2api",...},
  {"id":"fast","description":"快速（通义千问）",...},
  {"id":"advanced","description":"Qwen3.8-Max（通义千问）",...},
  {"id":"private","description":"专属模型（Qwen专属模型）",...},
  {"id":"flagship","description":"旗舰（智谱 GLM）",...},
  {"id":"ds-flash","description":"DeepSeek4.1-Flash（DeepSeek4.1-Flash）",...}
],
 "sygj":{"source":"catalog","default_model_id":"balanced","note":"model 参数当前仅回显…"}}
```

注意：**界面展示名 ≠ 内部 id**——界面里的「Qwen3.8-Max」内部 id 是 `advanced`，「均衡」是 `balanced`。
内部辅助/审批模型（`internal-general` 等）不在 `/v1/models` 里；调试端点 `GET /sygj/models`（需 `SYGJ_DEBUG=1`，设了 token 需鉴权）可看完整分组。

`model` 参数**仍然只回显**：实际用哪个模型由生意管家当前选择决定。按请求切模型需要复刻它的会话级
`config.update` payload（内部含 consumerKey，尚未打通），见 README「限制」。

### POST /v1/chat/completions

请求体就是标准 OpenAI 格式：

```json
{"model":"advanced","messages":[{"role":"user","content":"用一句话介绍你自己"}],"stream":false}
```

非流式响应（节选）：

```json
{"id":"chatcmpl_...","object":"chat.completion","created":1794404xxx,"model":"advanced",
 "choices":[{"index":0,"message":{"role":"assistant","content":"我是生意管家，你的 AI 经营助理……"},"finish_reason":"stop"}],
 "usage":{"prompt_tokens":34321,"completion_tokens":52,"total_tokens":34373},
 "sygj":{"session_id":"3dbd...","run_id":"turn_...","latency_ms":12345,"model_reported":"advanced"}}
```

流式：`"stream":true`，返回 `text/event-stream`：
- 逐段 `delta.content`（正文增量）
- **`delta.reasoning_content`**（思考过程，DeepSeek 风格；`"stream_thinking":false` 或 `SYGJ_STREAM_THINKING=0` 关闭）
- **注释行** `: sygj-status {...}`（当前阶段，如「正在检索可用技能...」）、`: sygj-interaction {...}`（待应答交互）与 `: sygj-keepalive {"status":…,"idle_ms":…}`（静默期心跳，默认每 15s），SSE 规范保证标准客户端忽略它们
- 空闲心跳：工具执行期上游可静默最长 `SYGJ_TOOL_TIMEOUT_MS`（默认 900s），心跳让连接与客户端空闲计时（`ask.mjs --stream` 默认 600s）保持活跃，`SYGJ_SSE_KEEPALIVE_MS=0` 可关闭
- 正常结束发 `finish_reason:"stop"` + `usage` + `sygj` 元信息 + `[DONE]`
- **失败时发结构化 `data: {"error":{...},"sygj":{...}}` 并结束**：不再把 `[错误] …` 混进正文，也不会伪装成 `finish_reason:"stop"`

响应头 `x-sygj-session` 是会话 id，`x-sygj-turn` 是本轮 id；`sygj.turn_id` / `sygj.status` 在所有响应与归档里都可见。

**交互（提问/权限）透传**：生意管家中途反问或请求授权时，轮次进入 `waiting_interaction`：

1. **流式调用**：交互以 `: sygj-interaction` 注释行实时推送；**流不会中断**，用 `POST /sygj/respond` 应答后同一条流继续输出最终结果。
2. **非流式调用**：**交互一出现就立即返回 408**（不再白等 300s 静默超时），错误体带完整交互：
   ```json
   {"error":{"message":"生意管家正在等待交互应答：提问：「…」…"},
    "sygj":{"session_id":"…","turn_id":"…","status":"waiting_interaction","interactions":[
      {"kind":"userQuestion","request_id":"req-x","actionable":true,"question":"选哪个方案？",
       "options":[{"label":"方案A"},{"label":"方案B"}],
       "respond_hint":"POST /sygj/respond {\"session_id\":\"…\",\"turn_id\":\"…\",\"request_id\":\"req-x\",\"text\":\"方案A\"}"}]}}
   ```
   轮次在 408 之后仍然存活，用 `/sygj/respond` 应答、`/sygj/turn` 轮询结果。
3. **应答**：`POST /sygj/respond {"session_id":"…","request_id":"req-x","text":"方案A"}`（权限用 `"granted":true`，选择类用 `"selected":[…]` 或 `"skip":true`，计划用 `"approved":true,"feedback":"…"`）。
   - `granted` / `approved` / `skip` **必须是 JSON 布尔值**；字符串 `"false"` 会被 400 拒绝（旧版会把它当成 `true`）。
   - 同一 `request_id` 只能应答一次：已应答/应答中再提交返回 **409**，不会重复打到上游。
   - `turn_id` 可选但会当**乐观锁**校验：传了且与当前活跃轮次不一致（多半是换了轮）返回 **409**，不会误答到别的轮次。
   - `interactions[].actionable` 区分「可应答请求」与「信息性记录」：`update.permissionReview`、`update.skillPermissionBlock` 只是审核记录，不会进 pending。
   - 权限的原始 UUID 与派生 `perm-N` 都存在时，只把派生 id 暴露为可应答；失败回退也只会落到**同工具同目标**的那一条。
4. 无人值守场景可设 `SYGJ_AUTO_ANSWER="按你的最佳判断继续"`（自动以该文本应答提问）和/或 `--auto-approve`（自动批准权限）。自动应答失败会回滚为「待人工应答」，不会留下假成功；此时正在等待的非流式请求会立即收到 408（带交互详情），可继续用 `/sygj/respond` 人工接管，不会卡到交互超时。

**超时语义（重要）**：三段计时彼此独立，且基于**滚动静默**（任何属于本轮的上游事件都会重置）：

| 阶段 | 计时 | 默认 | 到点行为 |
|---|---|---|---|
| 正常运行 | `SYGJ_TIMEOUT_MS` | 300s | 视为上游挂死：取消并按 504 收尾 |
| 工具执行中 | `SYGJ_TOOL_TIMEOUT_MS` | 900s | 同上（工具期上游完全不发事件，必须用长窗口） |
| 等待交互 | `SYGJ_INTERACTION_TIMEOUT_MS` | 900s | 取消并按 `interaction_timeout` 收尾（408 之后才进入这一段） |
| 任意阶段 | `SYGJ_MAX_TURN_MS` | 1h | 绝对上限，强制取消（`max_turn`） |

> **工具执行期为什么单独计时**：实测（`test/live-liveness.mjs`，真实 `bash sleep 60`）显示，工具执行的
> 60 秒窗口内页面侧只收到 4 条 `traceSpan`，且全在窗口开头的 0~26ms，下一次事件要等工具结束才到——
> 也就是**工具跑起来之后上游完全静默**。若沿用 300s 静默超时，任何超过 5 分钟的工具都会被误杀
> （生意管家自身 bash 上限就是 600s）。网关在收到 `toolCall(status=running)` 时切到工具窗口，
> 收到 `toolCallResult` 后切回常规窗口。

另有取消隔离窗口（`SY-13` 保守方案）：超时/断开后向旧轮发 `session.cancel`，在取消未被确认、旧轮终态未到达、或保守窗口 `SYGJ_CANCEL_DRAIN_MS`（默认 3s，从取消确认起算；0 恢复「确认即放开」）内，同 session 新请求返回 409（`取消中`，可重试）；取消未被确认时最多等到 `SYGJ_CANCEL_GRACE_MS`（默认 10s）硬上限；旧轮 `sessionEnd` / 致命错误终态到达可提前放开。该策略在离线 e2e（假 CDP）覆盖，真实 AgentHub 取消后的迟到事件时序仍待真机确认。

**跨轮隔离**：网关给每轮分配 `turn_id` 并作为 `traceId` 传给上游；只接受带本轮 trace 或本轮 `sessionStart` 之后的事件，旧轮的迟到分片/结束事件会被丢弃。同一 session 的并发仍返回 409。

**多轮会话**：不传 session 时（每次新开生意管家会话），OpenAI 客户端每次重发的完整 `messages` 历史会转成
`session.prompt.history`（`[{role, content}]`，取最近 40 条）一起发过去，所以上下文能延续。历史有字符预算：
总字符 `SYGJ_HISTORY_MAX_CHARS`（默认 100000）、单条 `SYGJ_HISTORY_ITEM_MAX_CHARS`（默认 20000），超出单条截断并加 `…[截断]`，
总预算从最近往前保留、更早的整条丢弃（避免超长历史/单条几 MB 直接塞给上游）。
响应头 `x-sygj-session` 给出本次会话 id；把该值放进下次请求的 `x-sygj-session` 头（或请求体 `session_id`）
可复用同一个生意管家会话。**显式复用 session 时上游会话自身已有上下文，默认不再重发 `messages` 历史**
（避免重复上下文与额外 token；如确需旧行为设 `SYGJ_REUSE_SESSION_HISTORY=1`）；不传 session 则每次新开一个。
`session_id` 只允许 `[A-Za-z0-9_-]{1,64}`，非法值返回 400（不再静默清洗成空串）。

```bat
curl -s http://127.0.0.1:8787/v1/chat/completions ^
  -H "content-type: application/json" ^
  -d "{\"model\":\"advanced\",\"messages\":[{\"role\":\"user\",\"content\":\"你好\"}]}"
```

系统提示词：`messages` 里的**所有** `system` 消息按原顺序以空行连接合并，再以 `[系统指令] ...` 前缀拼进用户消息（不再只取第一条；生意管家的系统提示词是它自己的，不覆盖）。

**工作目录**：不传时自动使用生意管家设置里的全局工作目录（`config.get().workDir`）。
想给某个请求指定（比如让它读写某个项目目录），传 `work_dir` 字段：

```json
{"messages":[...],"work_dir":"D:\\AI Projects\\某项目"}
```

> 不传且全局目录为空时，生意管家的 bash / 文件类工具会直接报「工作目录未设置」。
>
> 也可以用 `x-sygj-workdir` 头，但**路径含中文时不要用头**——HTTP 头只允许 latin1，
> 客户端（fetch/axios）会在发送前就抛 `Cannot convert argument to a ByteString`。含中文一律走 `work_dir` 字段。

### POST /sygj/prompt（原生端点，便于非 OpenAI 客户端）

```json
{"session_id":"可选，不传自动生成","content":"帮我查一下店铺今天的访客数","wait":true,
 "work_dir":"可选，不传用生意管家全局工作目录",
 "history":[{"role":"user","content":"上一轮的问题"},{"role":"assistant","content":"上一轮的回答"}]}
```

`history` 可选，用于带上下文（同样套用上面的 40 条 / 总字符 `/…[截断]` 预算）；`wait:false` 时返回 202 `{session_id,turn_id,status:"accepted",poll}`（适合异步触发）；
其它情况等本轮完成后返回 `{session_id,turn_id,run_id,trace_id,status,content,usage,latency_ms,interactions}`。

### 调试端点（默认关闭）

这些端点的能力等价于「在生意管家页面执行任意 JS / 写任意 PNG」，所以**默认不注册（404）**。
需要时设置 `SYGJ_DEBUG=1`；其中 `eval` / `shot` / `selftest` 还**必须**同时设 `SYGJ_API_TOKEN=<token>`（`models` / `targets` 只读，不要求 token；设了 token 后仍走统一鉴权）：

| 端点 | 作用 |
|---|---|
| `POST /sygj/eval` `{"expr":"1+1"}` | 在生意管家页面执行一段 JS，返回结果 |
| `POST /sygj/shot` `{"file":"shot.png"}` | 截生意管家窗口到 `./shots/`（文件名只允许 `[A-Za-z0-9_-]{1,64}.png`） |
| `POST /sygj/selftest` `{"prompt":"..."}` | 服务内部直接跑一轮完整对话，用于验证链路 |
| `GET /sygj/targets` | 列出 CDP 可见的页面 target（只依赖 `SYGJ_DEBUG=1`，不要求 token） |
| `GET /sygj/models` | 完整模型目录（含 internal 分组；只依赖 `SYGJ_DEBUG=1`，只读不要求 token） |

排查类端点（默认开启，但设置 token 后需带鉴权）：

| 端点 | 作用 |
|---|---|
| `GET /sygj/turns` | 活跃 + 最近轮次列表（发现交互等待中的轮次） |
| `GET /sygj/turn?turn_id=…` | 精确查询某一轮：状态/待应答交互；结束后返回完整结果 |
| `GET /sygj/turn?session_id=…` | 该 session 的最新一轮 |
| `POST /sygj/respond` | 应答交互（提问/权限/选择/计划审批），见上文「交互透传」 |

> `/sygj/eval` 等价于在生意管家页面里执行任意 JS，只在本机自用；不要把 8787 暴露到网络。

### GET /health

```json
{"ok":true,"service":"sygj2api/0.3.0","cdp":{"connected":true}}
```

只读服务缓存的连接状态（**不触发 CDP 连接/重连**，毫秒级返回）；未鉴权只返回 `ok` / `service` / `cdp.connected`（`ok=true` 要求 CDP 已连接且页面桥就绪，否则 503）。`/sygj/health` 同义。

完整诊断在鉴权后的 `GET /sygj/status`（设了 `SYGJ_API_TOKEN` 需带鉴权头；同样只读缓存状态、不阻塞，未就绪返回 503）：

```json
{"ok":true,"service":"sygj2api/0.3.0","pid":12345,
 "cdp":{"host":"127.0.0.1","port":9222,"connected":true,
 "page":{"url":"sygj://sygj.taobao.com/chat/...","title":"生意管家"}},"active_turns":[],"draining_sessions":[],
 "auto_approve":false,"timeout_ms":300000,"interaction_timeout_ms":900000,"debug_endpoints":false}
```

## 配置（环境变量 / 命令行）

| 变量 | 默认 | 说明 |
|---|---|---|
| `SYGJ_PORT` / `--port` | 8787 | 监听端口（仅 127.0.0.1） |
| `SYGJ_CDP_HOST` / `SYGJ_CDP_PORT` | 127.0.0.1 / 9222 | 生意管家 CDP 地址 |
| `SYGJ_API_TOKEN` / `--token` | 空 | 设置后要求 `Authorization: Bearer <token>` 或 `x-api-key`；调试端点也依赖它 |
| `SYGJ_TIMEOUT_MS` | 300000 | **滚动静默超时**：多久没有任何上游事件才算挂（有事件就重置） |
| `SYGJ_TOOL_TIMEOUT_MS` | 900000 | **工具执行期上限**：工具期间上游完全静默，用独立长窗口（默认 900s > bash 上限 600s） |
| `SYGJ_INTERACTION_TIMEOUT_MS` | 900000 | **交互等待上限**（与静默超时相互独立）：从交互出现开始计，到点取消 |
| `SYGJ_MAX_TURN_MS` | 3600000 | 单轮绝对上限，防止无限跑（终态 `max_turn`） |
| `SYGJ_CANCEL_GRACE_MS` | 10000 | 取消隔离硬上限：取消未被确认/旧轮终态未到时，同 session 最多 409 这么久（到点必放开） |
| `SYGJ_CANCEL_DRAIN_MS` | 3000 | 取消确认后的保守窗口：继续等旧轮终态；终态到达可提前放开，=0 恢复确认即放开（SY-13） |
| `SYGJ_MAX_ACTIVE_TURNS` | 8 | 全局活跃轮次上限，超过返回 429 |
| `SYGJ_HEARTBEAT_MS` | 30000 | CDP 心跳探活间隔。=0 关闭 |
| `SYGJ_HEARTBEAT_MAX_FAILS` | 2 | 连续失败几次才判定断连（避免一次页面卡顿误杀在途轮次） |
| `SYGJ_WORKDIR` / `--workdir` | 空 | 默认工作目录覆盖：所有未显式指定 work_dir 的请求都用它（优先级：请求 > 此变量 > 生意管家全局配置）。`start-sygj2api.cmd` 默认设为项目目录 |
| `SYGJ_STREAM_THINKING` | 1 | =0 关闭 SSE 的 `reasoning_content` 思考流 |
| `SYGJ_SSE_KEEPALIVE_MS` | 15000 | SSE 注释心跳 `: sygj-keepalive` 间隔（毫秒）；=0 关闭 |
| `SYGJ_HISTORY_MAX_CHARS` | 100000 | 会话历史总字符预算（从最近往前保留，超出丢弃更早的整条）；=0 不限制 |
| `SYGJ_HISTORY_ITEM_MAX_CHARS` | 20000 | 单条历史字符上限（超出截断并加 `…[截断]`）；=0 不限制 |
| `SYGJ_REUSE_SESSION_HISTORY` | 0 | =1 时显式复用 session 仍重发 `messages` 历史（默认不重发） |
| `SYGJ_AUTO_ANSWER` | 空 | 非空时自动以该文本应答上游提问（无人值守；谨慎开启）。**`start-sygj2api.cmd` 默认已设置**，见「启动 / 停止」警示 |
| `SYGJ_AUTO_APPROVE` / `--auto-approve` | 0 | =1 时自动批准权限请求（谨慎开启）。**`start-sygj2api.cmd` 默认已注入 `--auto-approve`**，见「启动 / 停止」警示 |
| `SYGJ_ALLOW_ORIGIN` | 空 | 允许的浏览器 Origin（逗号分隔）。默认拒绝一切带 Origin 的请求 |
| `SYGJ_DEBUG` | 0 | =1 时启用调试端点（`eval`/`shot`/`selftest` 还需设置 `SYGJ_API_TOKEN`；`models`/`targets` 只读） |
| `--debug` | 关 | 只打开本进程详细日志（stdout），**不**开放调试端点；与 `SYGJ_DEBUG` 不是一回事 |

> 参数缺失一律 fail-fast：`--token`、`--workdir`、`--port` 等 flag 后面没有取值时直接退出码 2，
> 不会静默回退成「无鉴权」或字面量 `"undefined"`。`--name=value` 写法同样支持。

## 限制与注意事项（重要）

- **依赖生意管家窗口在运行**：它是 API 的执行体；窗口关了 API 就 503。CDP 断开后服务会自动重连；
  断开时在途轮次会立即以 `cdp_lost` 终结（不会让客户端白等满静默超时）。
- **会话会出现在生意管家界面里**：每次请求对应一个真实会话，可在「最近会话」中看到（这也是可观测性的好处）。
- **工具/权限**：复杂任务会走生意管家的工具链。遇到提问/权限/选择类交互，轮次进入 `waiting_interaction`：
  流式调用通过注释行实时收到并保持流；非流式会**立即**返回 408 + 交互详情，用 `POST /sygj/respond` 应答，
  再用 `GET /sygj/turn` 轮询结果。`SYGJ_AUTO_ANSWER` / `--auto-approve` 可无人值守放行（有风险）。
  注意上游自身有提问超时机制（超时按默认选项继续），所以交互窗口不是无限的。
- **模型参数不生效**：`model` 只回显，实际模型由生意管家配置决定，避免把两套配置搞乱。
- **同一 session 同一时刻只能跑一轮**：并发用第二个请求会得到 409（取消隔离窗口内也是 409，提示「取消中」，可重试），
  换 session 或等上一轮结束。
- **仅本机**：服务只绑定 `127.0.0.1`，且校验 `Host` 必须是 `127.0.0.1`/`localhost`（挡 DNS rebinding）；
  跨站请求按 `Sec-Fetch-Site` 与 `Origin` 双重拒绝。浏览器页面要调用需显式设 `SYGJ_ALLOW_ORIGIN`。
- 长任务只要持续有输出就不会被静默超时误杀；HTTP 客户端超时仍建议 ≥ 600s。
- 本网关不会修改生意管家的配置/数据，只调用它自己的会话接口（`config.update` 等写接口没有被暴露）。

## 文件清单

| 文件 | 作用 |
|---|---|
| `server.mjs` | 组合根：解析环境变量/命令行配置、装配依赖、启动与优雅退出（SY-9 拆出后仅 220 余行） |
| `lib/cdp-page.mjs` | CDP 连接层（选页/连接/页面桥安装校验/prompt/cancel/应答/心跳/模型目录） |
| `lib/turns.mjs` | 会话/轮次状态机（watchdog 计时、事件归属、交互解析/自动应答、取消 draining、归档与视图） |
| `lib/openai.mjs` | OpenAI 协议转换与 SSE 编码纯函数（`messageText`/`budgetHistory`/`buildHistory`/`encodeSseData`/`encodeSseComment`/`respondPayloadError`） |
| `lib/http-router.mjs` | HTTP 路由层（Host/Origin 校验、健康/状态、模型目录、chat/native/sygj/调试端点） |
| `start-agent-hub.cmd` | 带 `--remote-debugging-port=9222` 启动生意管家（含单实例竞态防护） |
| `start-gateway.cmd` | 一键全链：启动生意管家(CDP) → 等 9222 真通 → 启动网关，已就绪时直接退出 |
| `start-sygj2api.cmd` | detached 启动网关，日志落 `server.log` / `server.err.log`，PID 写 `server.pid` |
| `stop-sygj2api.cmd` | 按 `server.pid` 定向停止网关（不误杀其他 node 进程） |
| `tools/cdp.mjs` | 调试工具（eval/shot 双子命令）：在生意管家页面执行 JS / 截窗口；端口支持 `SYGJ_CDP_PORT` |
| `cdp_eval.mjs` | 薄转发 → `tools/cdp.mjs eval`（旧命令与退出码契约不变） |
| `screenshot.mjs` | 薄转发 → `tools/cdp.mjs shot`（旧命令契约不变） |
| `lib/cdp-mini.mjs` | 零依赖迷你 CDP 客户端（连接/选页/send/evaluate），调试工具与 live-liveness 共享 |
| `lib/constants.mjs` | 失败终态常量（server.mjs 与 ask.mjs 共享，新增终态只改这一处） |
| `tools/recon/calibrate.mjs` | 【一次性侦察，已归档】抓 `agent:notification` 事件流到 `tools/recon/capture.json` |
| `tools/recon/probe_ask.mjs` | 【一次性侦察，已归档】抓交互通知真实 method 名（对上游提问做一次全量 tap；结论已固化进桥版本 4） |
| `tools/recon/find-config-update.mjs` | 【一次性侦察，已归档】在 renderer 产物里搜 `config.update` 调用点（结论已进「限制」；`--assets` / `SYGJ_RECON_ASSETS` 指定解包目录，输出 `tools/recon/out/`） |
| `ask.mjs` | 命令行调用工具（stdout 只有回答正文，诊断走 stderr），给 ZCode/DSH/任何 shell 用 |
| `INTEGRATIONS.md` | 在 ZCode / DSH 里接入的配置说明 |
| `test/e2e.mjs` | 离线端到端测试：假 CDP 冒充生意管家，覆盖流式/多轮/409/取消/取消隔离窗口（SY-13）/交互必填校验/幂等/跨轮隔离/鉴权/Host/Origin 白名单/健康检查/断连（146 项，`node test/e2e.mjs` 或 `npm test`） |
| `test/unit.mjs` | 纯函数最小单测（26 项，`node test/unit.mjs`）：`lib/openai.mjs` 的 `messageText` / `budgetHistory` / `buildHistory` / SSE 编码 / `respondPayloadError` / `errBody` |
| `test/_helpers.mjs` | 测试共享工具：check 计数器/freePort/waitPort/sseCollect/sleep |
| `test/live.mjs` | 活体测试：打真实 AgentHub（消耗真实额度）。冒烟默认；`--interaction` 带交互用例；`--extra` 只跑边界专项（跨轮隔离/应答幂等/交互宽限/断开取消，原 test/live-extra.mjs 已并入） |
| `test/live-liveness.mjs` | 活体活性测量：装全量 tap 跑长工具，分析工具期事件间隔（`--sleep 60 --short-timeout 5000`） |
| `archive_docs/` | 历史文档归档（HANDOFF/PLAN，只读；preload 契约已摘录进本文末尾附录）。早期侦察产物 archive/ 已外移 `../_cold_backup/` |
| `package.json` | 仅声明 type:module 与 scripts（start/test/live），无任何 npm 依赖 |
| `README.md` | 本文档 |

## 排错

| 现象 | 处理 |
|---|---|
| `/sygj/status` 503（`ok:false`），`未找到生意管家页面` | 生意管家没带 CDP 启动。退出它，运行 `start-agent-hub.cmd` |
| `/sygj/status` 503（`ok:false`），`window.electronAPI.agent 不可用` | CDP 连到了登录页：先在生意管家界面完成登录/进入会话页 |
| `bad option: --remote-debugging-port=9222` | 从 DSH shell 启动时没清 `ELECTRON_RUN_AS_NODE=1`；改用 `start-agent-hub.cmd` |
| `/health` 200 但请求超时 | 看 `server.log` 是否有「交互请求」；复杂任务或权限确认会阻塞。超时后会自动 `session.cancel` |
| 408 `正在等待交互应答` | 交互出现时非流式会立即 408（不是故障）。按 `sygj.interactions[].respond_hint` 应答，再查 `/sygj/turn` |
| 409 `该 session 正在执行` | 同一 `x-sygj-session` 并发了两轮；等上一轮结束或换 session |
| 409 `上一轮正在取消中` | 上一轮超时/断开后的取消隔离窗口内（默认保守 3s，上限 `SYGJ_CANCEL_GRACE_MS` 10s）；等松开后重试或换 session |
| 429 `并发轮次已达上限` | 同时活跃轮次超过 `SYGJ_MAX_ACTIVE_TURNS`（默认 8）；减少并发 |
| 502 `CDP 已断开` / `cdp_lost` | 生意管家退出或页面刷新；重启它，服务会自动重连 |
| 403 `不允许的 Origin` | 浏览器页面调用被拒。确需网页调用时设 `SYGJ_ALLOW_ORIGIN=http://你的页面源` |
| 403 `不允许的 Host` | 用了非 `127.0.0.1`/`localhost` 的 Host（含 DNS rebinding）；用正确地址访问 |
| 404 访问 `/sygj/eval` | 调试端点默认关闭；设 `SYGJ_DEBUG=1` + `SYGJ_API_TOKEN` 后改用 POST |
| 端口被占 | `SYGJ_PORT=8790 node server.mjs`（启动失败会打印 `[启动失败]` 并非 0 退出） |
| 页面刷新/应用重启 | 服务会自动重连；进行中的请求会立即失败并提示重试 |

## 附录：preload / agent-core 逆向契约（存档）

> 来源：早期 PLAN.md（2026-11-11 静态分析，app.asar 解包）的「重要结论 / 契约」节。
> 完整原文见 `archive_docs/PLAN.md` 与 `archive_docs/HANDOFF.md`（历史计划/交接，执行步骤均已完成，只读存档）。

### 为什么走 CDP 而不是官方控制面

- 官方 App-Control HTTP 服务在发布包里被 **build gate 硬关**（`packageMode:"publish"` 下 runtimeManager 返回 null）；
  带 `--app-control` 启动只会打日志 `[AppControl] disabled by build gate`。DesktopE2EDebugServer 同样被关死。
- 因此唯一可行通道是 CDP（`--remote-debugging-port=9222`）+ preload 暴露的 `window.electronAPI.agent`。

### preload 契约（resources/app.asar → out/preload/index.cjs）

- `window.electronAPI.agent.send(method, params)` → `ipcRenderer.invoke("agent:send", method, params)`
- `window.electronAPI.agent.start()` / `status()`
- `window.electronAPI.agent.onNotification((method, params) => …)` ← 通道 `agent:notification`（服务端推送/流式事件）
- `onLog` / `onRestarted` / `onProcessExit`
- 交互应答：respondPermission / respondUserQuestion / respondProductSelect / respondImageSelect /
  respondVideoSelect / respondFileSelect / respondPlanApproval / respondBatchJobApproval / respondRemoteAction
  （网关实际使用的签名与参数顺序见 server.mjs `respondInteraction`；answers 必须传 JS 对象字面量而非 JSON 字符串）

### agent-core 方法名（renderer assets 已确认）

`session.prompt`（发消息）、`session.cancel`、`session.setWorkDir`、`session.remote.resume`、
`config.update`、`config.capture`、`cron.tasks`、`cron.toggle`、`skills.reload`、`mcp.*`、`memory.list` 等。

### Claw Bridge（备用通道，未作主路径）

agent-core（Go）自建 HTTP 服务，`127.0.0.1:28003`，鉴权 `Authorization: Bearer <CLAW_BRIDGE_SECRET>`
（完整 secret 只在 agent-core 进程环境变量里，日志仅打印前 8 位）。路由只有 `/claw/*`：

- `POST /claw/eval-script`：在内嵌浏览器执行商家 JS（scene 默认 taobao）
- `POST /claw/get-cookie`：取登录态 Cookie（含 httpOnly）
- `POST /claw/platform-api`：素材/文件上传等平台接口
