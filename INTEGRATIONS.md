# 在 ZCode / DSH 里接 sygj2api

把本机生意管家（AgentHub）当成一个 OpenAI 兼容的模型端点，供你的 harness 调用。

前提：网关在跑（`http://127.0.0.1:8787`），生意管家带 CDP 在跑。验证：`curl http://127.0.0.1:8787/health` 应返回 `"ok":true`。

> ⚠️ **无人值守警示**：若网关是用 `start-sygj2api.cmd` / `start-gateway.cmd` 启动的，则默认已开启
> `--auto-approve`（**自动批准全部权限请求**）与 `SYGJ_AUTO_ANSWER`（**自动应答上游提问**），
> 交互不会回到你的 harness 手里。`server.mjs` 本身两者默认关，只有这两个脚本会打开。
> **关闭方法**：改用手动启动 `node server.mjs --port 8787`（不带 `--auto-approve`、不设 `SYGJ_AUTO_ANSWER`）；
> 或编辑 `start-sygj2api.cmd`，删除 `[AUTO-1/2]` 标记行并从 `[AUTO-2/2]` 标记的 `ArgumentList` 移除 `'--auto-approve'`。
> 实际状态看 `GET /sygj/status` 的 `auto_approve` 字段（设了 `SYGJ_API_TOKEN` 需带鉴权头）。详见 README「启动 / 停止」。

---

## 0. 通用事实（两个 harness 都一样）

| 项 | 值 |
|---|---|
| Base URL | `http://127.0.0.1:8787/v1` |
| API Key | 任意非空字符串（当前未设 `SYGJ_API_TOKEN`；设了就用那个值） |
| Model ID | 真实目录见 `GET /v1/models`：`advanced`(Qwen3.8-Max) / `balanced`(均衡) / `fast`(快速) / `ds-flash`(DeepSeek4.1-Flash) / `flagship`(GLM旗舰) / `private`(专属) |
| 协议 | OpenAI Chat Completions（`/v1/chat/completions`，支持 `stream`） |

> 注意：**model 参数目前只回显**，实际模型由生意管家当前选择决定。界面里的「Qwen3.8-Max」= 内部 id `advanced`。
> 按请求切模型还没打通（需要复刻它的会话级 config.update，内部依赖 consumerKey）。

**四条硬约束**，写进任何配置前先确认：

1. **客户端超时必须 ≥ 300s**，长任务建议 `--stream`（流式空闲超时）或 ≥600s。生意管家跑「查数/巡检」这类任务经常 2–5 分钟，默认 60s 客户端会先断（服务端随后 `session.cancel`，任务白跑）。
2. **不要开并发**。同一 session 同时只能跑一轮；生意管家是单窗口执行体，并发只会互相阻塞、409 或 429。
3. **会真实占窗口**。每次请求都在生意管家界面里开一个真实会话，且可能在 `work_dir` 里真实读写文件。
4. **只从 127.0.0.1/localhost 访问**。网关校验 Host，且拒绝跨站请求；不要把 8787 暴露到网络。

---

## 1. DSH

DSH 走 `llm-pi-ai` 插件，provider 直接写在 profile 的 patch 层。

**文件**：`<USERPROFILE>\.dsh\profiles\desktop\cordis.patch.yml`

在 `- id: llm-pi-ai` 的 `providers:` 下加一项（和现有 `qoder` / `trae` 同级）：

```yaml
- id: llm-pi-ai
  name: "@deepseek-ai/dsh-llm-pi-ai"
  config:
    providers:
      qoder: { ... 保持原样 ... }
      trae:  { ... 保持原样 ... }
      # ↓ 新增
      sygj:
        displayName: 生意管家
        apiKeyEnv: SYGJ_API_KEY
        api: openai-completions
        baseURL: http://127.0.0.1:8787/v1
        models:
          - id: advanced
            name: 生意管家 (advanced)
            contextWindow: 128000
            maxTokens: 8192
```

**然后设环境变量**（`apiKeyEnv` 读的就是它）：

```powershell
[Environment]::SetEnvironmentVariable("SYGJ_API_KEY", "sygj-local", "User")
```

改完重启 DSH。

**切换默认模型**时改 `agent-default-model`：

```yaml
- id: agent-default-model
  name: "@deepseek-ai/dsh-agent-default-model"
  config:
    provider: sygj
    model: advanced
    reasoningEffort: max
```

> ⚠️ 更推荐**不要改默认模型**，而是在具体任务里临时指定。理由见第 3 节。

---

## 2. ZCode

ZCode 和 DSH 不一样：`provider_config.json` 里只有 `opencode-go-responses` 一个 provider，且结构是「模板实例化」的（`providerId` + `templateId` 成对出现），没有观察到「自定义 OpenAI 端点」的字段。直接改这个文件风险高（版本升级可能覆盖，字段语义未公开）。

**推荐做法：不改 ZCode 的 provider 配置，改用 MCP/工具方式调用。**

### 2a. 方式一：给 ZCode 加一个本地工具（推荐）

项目里已经有现成的 [ask.mjs](ask.mjs)，直接让 ZCode 通过 shell 调：

```bash
node "D:\AI Projects\sygj2api\ask.mjs" "查一下店铺今天的访客数"
```

`ask.mjs` 的其他用法：

```bash
node ask.mjs --workdir "D:\AI Projects\demo" "把 data.csv 按月份汇总"   # 指定工作目录
node ask.mjs --stream "写个长报告"                                # 流式打印
node ask.mjs --session <id> "接着上一个问题"                       # 复用会话
```

> 位置参数全部拼成任务描述，**不要**把目录当第二个参数传（`node ask.mjs "任务" "D:\dir"` 会把路径写进提示词）；
> 指定目录一律用 `--workdir`。

约定：**stdout 只有回答正文**；终态不是 `done` 时 stdout 不输出任何内容并以非零退出码结束，诊断信息全部走 stderr。

环境变量：`SYGJ_BASE`（默认 `http://127.0.0.1:8787`）、`SYGJ_API_TOKEN`、`SYGJ_TIMEOUT`（毫秒，默认 600000）。

### 2a-2. 交互（提问/权限）怎么处理 —— 给 harness 的关键约定

生意管家执行任务时可能**中途反问**（「选哪个方案？」）或请求授权。轮次会进入 `waiting_interaction`，处理路径：

```bash
# 1) 发任务（非流式）。一旦上游反问/要权限，立刻返回 408，退出码 3，stderr 打印问题+选项+request_id
node ask.mjs "分析一下店铺近7天数据"
#    → 失败 408: 生意管家正在等待交互应答：提问：「选哪个方案？」…

# 2) 看待应答交互（含 turn_id）
node ask.mjs status --session <上一步stderr里的session id>

# 3) 应答（文本回答；权限用 --grant/--deny；选择类用 --select A,B 或 --skip）
node ask.mjs respond --session <sid> --request <request_id> --text "方案A" --wait

# 或者偷懒：3') 直接轮询拿最终结果（轮次仍在后台存活）
node ask.mjs result --session <sid>
```

**给调用 agent 的提示**（写进你的 harness 提示词里）：ask.mjs 退出码 **3 = 等待交互**，
此时读 stderr 里的问题和选项，自行决策后用 `respond --text`（或 `--grant`）应答，再用 `result` 拿结果。
轮次不是正常完成（超时/取消/CDP 丢失等）时退出码为 **1**，且 stdout 不输出正文，避免把半截内容当结果。
无人值守可设 `SYGJ_AUTO_ANSWER="按你的最佳判断继续"` 让网关自动应答提问（注意：`start-sygj2api.cmd` 启动的网关**默认已设**，见开头警示）。

超时语义（运行期滚动静默 / 工具执行期 / 交互宽限 / 绝对上限，四段独立）：
以 README「超时语义（重要）」表为唯一出处，此处不重复维护。

所以任务只要持续有输出就不会被杀。`ask.mjs` 在流式模式下用**滚动空闲超时**（默认 600s 无数据才断），
非流式请求仍有 600s 总时长上限——若预计更久，加 `--stream`。

### 2b. 方式二：如果真的想让它当 provider

需要先确认 ZCode 当前版本是否支持自定义 provider。可以看设置界面「模型 / Provider」里有没有「添加自定义 OpenAI 兼容服务」之类的入口。如果有，照第 0 节的四个字段填；如果没有，就不要改 `provider_config.json`——那个文件的 `templateId` 必须匹配内置模板 ID，乱填会导致 provider 加载失败。

---

## 3. 为什么不建议让生意管家当主模型

这不只是性能问题，是**语义不匹配**：

| 场景 | 结果 |
|---|---|
| 闲聊 / 高频小请求 | 每次固定 ~34k tokens 的 prompt 成本，慢且贵 |
| 代码编辑 | 它的技能链是「经营分析 + 报表 + 文档」，不是编辑器 |
| 需要澄清时 | 轮次进入 `waiting_interaction`，可应答（见 2a-2）或设 `SYGJ_AUTO_ANSWER` |
| 需要授权时 | `server.mjs` 默认不自动批准（`--auto-approve` 开启才放行）；但 `start-sygj2api.cmd`/`start-gateway.cmd` 启动时**默认已开**，见开头警示。交互流程同上 |
| 并发 | 单窗口串行，第二个请求 409 |

**适合的用法**：让主模型**把明确的任务派给它**，拿回结果再处理。也就是第 2a 节那个脚本的形式。

---

## 4. 给你的具体建议

**DSH**：加一个 `sygj` provider（第 1 节），但**保持 `agent-default-model` 指向 `dsh-opencode-go`**。需要时在对话里说「用 sygj 的 advanced 模型跑这个任务」，或者显式切模型。这样日常用主模型，遇到经营数据类任务再切。

**ZCode**：用 `ask.mjs`（第 2a 节）。你在 ZCode 里本来就能跑 bash，这是零配置的路子。

---

## 5. 常用调用示例

一次明确的任务：

```bash
node "D:\AI Projects\sygj2api\ask.mjs" --workdir "D:\AI Projects\demo" "统计 data.xlsx 里各渠道的销售额，输出 Markdown 表格"
```

指定工作目录（不传则用生意管家设置里的全局目录 `D:\AI Projects\demo`）：

```bash
node "D:\AI Projects\sygj2api\ask.mjs" --workdir "D:\AI Projects\demo" "把 data.csv 按月份汇总"
```

> 别把中文路径塞进 `x-sygj-workdir` 头——HTTP 头只允许 latin1，客户端会直接抛
> `Cannot convert argument to a ByteString`。`ask.mjs` 内部已经改成走请求体了。

多轮（复用 session）：

```bash
# 第一次，从 stderr 抄下 session id
node "D:\AI Projects\sygj2api\ask.mjs" "读一下 data.csv 的结构"
# 第二次带上它，或直接重发完整上下文
```

要带上下文更简单的方式是重发完整 `messages`（网关会自动转成上游 `history`；仅在**不传 session** 新开会话时生效——
显式复用 `session_id` / `x-sygj-session` 时上游会话已有上下文，默认不再重发 `messages` 历史，确需重发设 `SYGJ_REUSE_SESSION_HISTORY=1`）：

```json
{"messages":[
  {"role":"user","content":"读一下 data.csv 的结构"},
  {"role":"assistant","content":"……上一轮回答……"},
  {"role":"user","content":"按月份汇总"}
]}
```

---

## 6. 排错

网关侧通用错误（409 并发/取消窗口、429 并发上限、502 cdp_lost、503 未带 CDP/登录页、403 Origin/Host、端口占用等）
以 README「排错」表为唯一出处，此处不重复维护。下面只列 harness/CLI 特有项：

| 现象 | 原因 / 处理 |
|---|---|
| `工作目录未设置，请先选择工作目录` | 网关版本过旧（<0.2.x）。新版会自动读全局 `workDir`；或用 `work_dir` 显式指定 |
| 客户端先超时 | 客户端超时 < 300s，改到 600s；更长的任务用 `--stream`（滚动空闲超时） |
| `408 正在等待交互应答` | 不是故障：上游在提问/要权限。按 stderr 的 request_id 用 `respond` 应答 |
| 返回内容里说「消息出现乱码」 | 请求体编码问题（Git Bash 里 curl 传中文常见）。用 `ask.mjs` 或 Node 脚本发，别用 shell 内联 JSON |
| `Cannot convert argument to a ByteString` | 客户端的头里塞了中文（多半是 `x-sygj-workdir`）。改用请求体 `work_dir` |
