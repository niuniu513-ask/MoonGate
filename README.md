# MoonGate · MoonBit365 本地 OpenAI 兼容网关

把本机 MoonBit365 桌面端已登录账号的 DeepSeek 模型额度，反代封装成本机可调用的 OpenAI 兼容接口，并附带一个零构建、离线可用的本地控制台。
> 当前版本：**v2.3.0**。Python 标准库 + `requests`，没有 Node 构建步骤，也不引入额外数据库服务。

![MoonGate 控制台总览](screenshots/overview-production.png)

## 登录方式：直接读本机登录态

网关**不保存账号密码，也不另做一套 MoonBit365 登录**。默认登录来源就是本机 MoonBit365 桌面端登录成功后写入的：

```text
D:\MoonBit365\data\Local\SeekMoon\auth.json
```

读取逻辑（`AccountManager._read_desktop_auth`）：

- 兼容 `{ "account": { "token": "...", "user": {...} } }` 与直接平铺的 `{ "token": "...", "user": {...} }` 两种结构；
- 只取 `token`、`login`、`user_id`、`avatar_url`，入库时 token 以明文保存在本机 `gateway.db` 供上游调用，令牌在前端与接口中始终打码；
- 每次挑选账号前都会重读 `auth.json`，桌面端刷新令牌或切换账号后**无需重启网关**，自动热更新并恢复账号为可用；
- 上游返回 `401/403` 时强制再读一次本机登录态；若拿到新 token，立刻用新凭据重试，不把刚刷新成功的账号误冷却；
- 控制台「账号池 → 同步本机登录」等价于立即强制重读一次。

**本机没有登录态或登录过期时，走原来的登录方式**：打开 MoonBit365 桌面端正常登录并保持登录态，网关下一次请求会自动生效。控制台「添加账号」也支持粘贴一枚已有的 MoonBit365 token，通过官方 `GET https://moonbit365.com/v1/auth/me` 验证后加入号池；这是手动录入旧登录态，不是账号密码登录。

## 快速启动

双击 `start.cmd`：它只负责在后台拉起无窗口守护器并立即退出，不保留终端窗口。后台服务已由计划任务托管时，双击不会重复启动网关。需要前台调试时才手动执行：

```powershell
D:\anaconda3\python.exe .\moonbit365_proxy.py --port 18080
```

启动后：

| 项目 | 地址 / 值 |
| --- | --- |
| 控制台 | <http://127.0.0.1:18080/panel/> |
| 健康检查 | <http://127.0.0.1:18080/health> |
| OpenAI Base URL | `http://127.0.0.1:18080/v1` |
| 模型 | `deepseek-flash`、`deepseek-v4-pro` |

默认只监听 `127.0.0.1`。首次运行控制台处于「仅本机、未启用入站鉴权」模式，方便原有客户端平滑升级。

### 本机部署位置与自启

- 项目、运行数据、日志和迁移备份统一放在 **`D:\MoonGate`**，网关运行不再占用 C 盘项目目录；`data/`、`logs/`、`backup/` 均已排除在 Git 之外。
- Windows 计划任务 **`MoonGate Gateway`** 用 `D:\anaconda3\pythonw.exe "D:\MoonGate\run-gateway.pyw" --wait-for-dsh` 启动无窗口守护器，工作目录 `D:\MoonGate`。`pythonw.exe` 不带控制台窗口，子进程也以 `CREATE_NO_WINDOW` 启动，所以常驻期间没有 PowerShell、CMD 或终端窗口。
- 登录后守护器检测到 DSH 即启动网关；Python 退出后约 3 秒自动拉起，健康检查正常时只监控、不重复启动。守护器和网关加入 Windows Job Object，守护器被结束时网关一并退出，避免遗留孤儿进程。
- `run-gateway.pyw` 与 `start.cmd` 都按自身所在目录定位程序、数据和日志，移动项目后无需改脚本内部路径；计划任务中的绝对路径需要随目录迁移一起更新。守护日志写入 `logs/supervisor.log`，网关标准输出/错误写入 `logs/gateway-runtime.log`（运行数据不随 Git 发布）。
- 迁移到 D 盘前的旧版文件、任务计划 XML 备份在 `D:\MoonGate\backup\`，仅作本机回滚，不随 Git 发布。

### 开启入站鉴权

打开控制台「API 密钥」→「生成密钥」。完整密钥只在生成时显示一次，服务端只保存 SHA-256 摘要。生成后所有 `/v1/*` 调用必须携带：

```http
Authorization: Bearer sk-mb365-...
```

撤销立即生效；即使撤销到 0 枚，鉴权也保持开启并返回 `401`，不会退回匿名模式。此时请生成新密钥或使用启动参数 `--api-key`。`--api-key` 与面板密钥可同时有效，启动参数密钥不出现在数据库中。

## 支持的路由

- `POST /v1/chat/completions`、`POST /chat/completions`
- `POST /v1/deepseek/chat/completions`、`POST /deepseek/chat/completions`
- `GET /v1/models`、`GET /v1/deepseek/models`
- `GET /health`
- `GET /panel/` 及 `/panel/api/*`（控制台接口默认只允许本机回环访问）
- `GET /panel/api/balance`（只读余额快照；`?force=1` 立即向当前上游查询）

`model`、`messages`、`stream`、`tools`、`temperature`、`max_tokens`、`thinking` 等字段转发给 MoonBit365 的 OpenAI 兼容上游；`reasoning_content` 原样透传。流式请求返回标准 `text/event-stream`，逐块转发并在结束时发送 `[DONE]`。上游网络抖动在收到响应头之前对同一账号最多做 5 次指数退避重试，不会把有效登录态误打入冷却。流式请求在首个真实输出前不会向客户端提交响应头，空流或早断会透明重试；已经开始的流若被上游中断，会发送 OpenAI 风格错误事件并如实记录为 502，不再伪报 200 成功。

### 真直连：绕过 TUN / fake-IP

很多代理客户端（FlClash、Clash Verge、Mihomo 等）开启 TUN 模式后会接管默认路由，并把域名解析成 `198.18.0.0/15` 的 fake-IP。此时只设置 `trust_env=False` 或清空 `HTTP_PROXY` 仍然会经过代理核心，节点抖动就会表现为上游流式响应中途 `Response ended prematurely`。

`--proxy` 留空（控制台「上游代理」留空）时，网关会：

1. 枚举本机物理网卡 IPv4（自动排除 `198.18.0.0/15` fake-IP、回环、链路本地地址）；
2. 从绑定该网卡源地址的 UDP socket 向真实 DNS 查询上游 A 记录，得到真实公网 IP；
3. 通过绑定同一物理网卡源地址的 TCP/TLS 连接直连上游（SNI 与证书校验仍针对 `moonbit365.com`，Host 头保持原域名）；
4. 物理直连不可用时回退普通直连（`trust_env=False`），不会因为 TUN 存在就拒绝工作。

路由发现约 0.2 秒，结果缓存 5 分钟并后台预热；连接失败会立即失效缓存并重新发现。`GET /health` 的 `direct` 字段会显示当前是否已进入 `physical-bypass` 以及使用的物理源 IP、上游真实 IP 与 DNS。填写了显式上游代理时则始终只走该代理，不启用物理直连。

兼容层会自动吸收新版 OpenAI 客户端的两个差异：移除上游不识别的可选字段 `store`，并把 `max_completion_tokens` 等价映射为 `max_tokens`。DSH Desktop（pi-ai `openai-completions`）携带 117 个工具定义、`stream_options.include_usage` 的完整流式请求已经实测返回 HTTP 200 并在界面显示回复。

## 客户端配置

适用于 Cherry Studio、NextChat、Open WebUI、DSH 自定义 provider、OpenAI SDK 等：

```text
Base URL : http://127.0.0.1:18080/v1
API Key  : 在控制台生成并保存的 sk-mb365-... 密钥（未开启鉴权时任意非空占位亦可）
Model    : deepseek-flash 或 deepseek-v4-pro
```

### DSH Desktop

DSH 模型菜单中会显示 **MoonGate · MoonBit365**，其下可直接选择 **DeepSeek Flash** 或 **DeepSeek V4 Pro**。MoonGate 未开启入站鉴权时，DSH 侧凭据填任意非空占位即可；若在控制台开启了入站鉴权，请把 DSH 的自定义 provider 凭据替换为控制台生成的 `sk-mb365-...`。

### Python SDK

```python
from openai import OpenAI

client = OpenAI(base_url="http://127.0.0.1:18080/v1", api_key="sk-mb365-你的密钥")
resp = client.chat.completions.create(
    model="deepseek-flash",
    messages=[{"role": "user", "content": "只回复：pong"}],
)
print(resp.choices[0].message.content)
```

### curl

```powershell
$env:MOONBIT365_KEY = "sk-mb365-你的密钥"

curl.exe -s http://127.0.0.1:18080/v1/chat/completions `
  -H "Content-Type: application/json" `
  -H "Authorization: Bearer $env:MOONBIT365_KEY" `
  -d "{\"model\":\"deepseek-flash\",\"messages\":[{\"role\":\"user\",\"content\":\"只回复：pong\"}]}"
```

流式 SSE：

```powershell
curl.exe -N http://127.0.0.1:18080/v1/chat/completions `
  -H "Content-Type: application/json" `
  -H "Authorization: Bearer $env:MOONBIT365_KEY" `
  -d "{\"model\":\"deepseek-flash\",\"stream\":true,\"messages\":[{\"role\":\"user\",\"content\":\"数到 10\"}]}"
```

## 控制台功能

- **总览**：请求总数、Token、成功率、平均延迟、首字延迟、Token 用量趋势、模型分布、最近请求、服务状态、**账户余额**；可一键复制 Base URL。
- **Playground**：网页内直接发消息测试整条链路，可选模型、系统提示、temperature、max tokens；展示正文、思考过程、耗时、Token 与 finish reason。
- **账号池**：同步本机登录态、查看登录名 / UID / 打码凭据 / 健康状态 / 统计；支持暂停恢复、手动 token 校验入池、删除手动账号。桌面端账号由 `auth.json` 自动维护。
- **请求日志**：分页、时间范围、状态与关键字筛选；点击行查看完整元数据（不含提示词、回复正文或凭据），支持导出 CSV。
- **模型**：读取上游模型列表并缓存，可手动刷新；点击卡片直接带模型进入 Playground。
- **API 密钥**：生成、一次性显示、前缀识别、撤销；旧密钥立即失效。
- **设置**：热更新上游地址、代理、模型缓存、连接 / 读取超时；校验范围并即时生效，进行中的请求不受影响。

界面为单文件 `panel.html`，支持浅色 / 深色主题、桌面侧栏和手机抽屉导航；宽表格在卡片内部横向滚动，不撑破页面。

### 余额显示

总览首屏右侧展示当前上游账号的真实余额：**可用余额、本月已用、累计已用、本周期重置时间**，并标明同步时间与登录账号。接口返回的限额字段若为空，界面只展示已用金额，不推算额度百分比。

- 打开总览时异步查询，成功后缓存 30 秒；停留在总览期间每 30 秒自动更新，也可以点卡片右上角的刷新按钮立即同步。
- 查询只读，不创建请求日志、不消耗模型 Token、不改变账号轮转的最近使用时间。余额来自上游余额接口（等价于桌面端的 `settings.balance`），不是从本地请求日志估算出来的。
- 刷新期间保留旧值并显示「同步中」；临时失败时保留上次成功数值，标记为旧数据并显示错误原因；首次读取失败显示「读取失败」，不把未知余额显示成零。
- 金额与时间戳只做数值归一化（人民币元、毫秒时间戳）和本机时区格式化；上游未返回的字段保持缺省。
- 修改上游地址、代理、超时等设置后会立即使余额快照失效，并按新配置重新读取；旧配置尚未返回的查询不会覆盖新快照。

## 数据与日志

- 默认数据目录为项目下 `data/`，可用 `--data-dir` 或 `MOONBIT365_DATA_DIR` 修改；核心文件 `data/gateway.db`（SQLite WAL）。
- 表格：`accounts`、`requests`、`daily_stats`、`api_keys`、`kv`（运行设置）。
- 请求日志只记录模型、状态、耗时、Token、账号标签、错误码等元数据；**不保存 messages、prompt 或 assistant 回复**。
- `gateway.db` 包含上游 token 明文与本地 API key 摘要，请按本机敏感文件保管，不要把 `data/` 提交到仓库。
- 桌面端退出后，只要本地 `auth.json` 仍在，网关就能继续使用；若用户退出登录导致 token 失效，请重新走 MoonBit365 原登录。

## 命令行参数

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `--host` | `127.0.0.1` | 监听地址 |
| `--port` | `18080` | 监听端口 |
| `--auth-file` | `D:\MoonBit365\data\Local\SeekMoon\auth.json` | 本机 MoonBit365 登录凭据 |
| `--upstream` | `https://moonbit365.com/v1/deepseek` | 上游 OpenAI 兼容 Base（以 `/v1/deepseek` 结尾） |
| `--proxy` | 空 | 上游代理，如 `http://127.0.0.1:7890` 或 `socks5://127.0.0.1:7890`；留空为真直连：自动绑定物理网卡绕过 TUN/系统/环境代理，失败回退普通直连 |
| `--api-key` | 空 | 可选的固定启动参数密钥；面板可另外生成多枚 |
| `--data-dir` | 项目下 `data` | SQLite 与控制台设置目录 |
| `--panel-public` | 关 | 允许非本机访问控制台（请同时配置入站密钥） |
| `--log-level` | `INFO` | 日志级别 |

对应环境变量：`MOONBIT365_PROXY_HOST`、`MOONBIT365_PROXY_PORT`、`MOONBIT365_AUTH_FILE`、`MOONBIT365_UPSTREAM`、`MOONBIT365_UPSTREAM_PROXY`、`MOONBIT365_PROXY_KEY`、`MOONBIT365_DATA_DIR`、`MOONBIT365_PROXY_LOG_LEVEL`。

## 升级与排障

- 旧版 v1 仅提供转发、无持久化数据；v2 首次启动会新建 `data/gateway.db` 并从 `auth.json` 自动导入桌面端账号。停止旧进程后启动新进程即可。
- 控制台账号为 0：确认桌面端已经在**同一 Windows 用户**下登录，且默认路径存在；或在「账号池」点「同步本机登录」。自定义路径用 `--auth-file`。
- 账号显示暂停 / 冷却：暂停可在界面恢复；网络错误会短重试，429/5xx 按 Retry-After 或默认冷却，认证失败 5 分钟后重试。若已重新登录桌面端，可点同步立即刷新。
- 所有请求 401：检查客户端是否带的是当前有效密钥；若面板没有密钥，生成新密钥（或重启并传 `--api-key`）。
- 所有请求 502/503：到控制台「账号池」「请求日志」查看具体错误；直连模式下确认本机到 `moonbit365.com:443` 的网络可达，以及 MoonBit365 桌面端登录状态。
- 请求日志排查：点击任意请求行查看 request id、账号、模型、状态、Token、首字与总耗时等元数据。
