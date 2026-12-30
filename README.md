<div align="center">

# Agent Confluo

**多平台 Agent 本地用量与日志分析看板**

简体中文 | [English](README.en.md)

*Confluo* 源自拉丁语「汇流」，将 **Antigravity**、**Claude Code**、**Codex**、**Pi**、**Grok Build**、**DSH** 与 **T3 Code** 等 Agent 平台的本地运行日志汇聚到同一个纯本地、只读隔离、零外网请求的可视化分析界面中。

[![Python 3.10+](https://img.shields.io/badge/Python-3.10%2B-3776ab?style=flat-square)](https://www.python.org/)
[![轻量依赖](https://img.shields.io/badge/运行时依赖-Py3.14%2B纯标准库%20%7C%20%3C3.14仅zstandard-16a34a?style=flat-square)](#快速开始)
[![纯本地隔离](https://img.shields.io/badge/隐私安全-纯本地零外网-0ea5e9?style=flat-square)](#隐私与只读安全设计)
[![开源协议 MIT](https://img.shields.io/badge/License-MIT-f59e0b?style=flat-square)](LICENSE)

</div>

![Agent Confluo 日间艺术主题总览](docs/screenshots/demo_a1_cat.png)

> 说明：本文档中的所有界面截图均在纯演示模式（`--demo`）下使用 100% 合成数据截取，仓库内不包含任何个人真实日志或账号信息。

## 界面与主题展示

看板内置 **28 套主题**（8 套原创「艺术」插画风格、**8 套原创「国风」水墨工笔与青花风格**，以及 12 套日夜极简配色），支持 0% 至 100% 卡片透明度调节、背景铺满或原比例切换，以及自动跟随浏览器语言的中英文界面一键切换（`中 / EN`）。

每套艺术与国风主题均配备独立的沉浸式视觉层：**专属长幅卡片边饰**（手账胶带、鎏金星盘标尺、爵士五线谱、海浪藤蔓与国风回纹流云等）、位于毛玻璃层之上与正文数据之下的**低透明绘本/山水水印**、在空白标题区按需自适应呈现的**主题线纹**（星座星图、声波、脚印、如意祥云等），以及精选**手绘水彩可点击交互贴纸**（静态零性能开销，点击触发轻粒子与结合实时数据的双语彩蛋气泡）。国风系列全套 32 张 WebP 画作与透明水彩贴纸按需懒加载，不拖慢首屏启动，且全部动效严守 GPU 合成层 `60 fps / 0 Layout`。

| 青绿金箔（国风日间 · 撒金山水与水彩贴纸） | 青花墨夜（国风暗夜 · 青花祥云与夜光桂枝） |
| :---: | :---: |
| ![Agent Confluo 青绿金箔国风主题](docs/screenshots/demo_cn1_emerald.png) | ![Agent Confluo 青花墨夜国风主题](docs/screenshots/demo_cn8_porcelain.png) |
| **星图观星（暗夜艺术 · 星座线纹与鎏金边饰）** | **晴日石榴（日间极简实底）** |
| ![Agent Confluo 星图观星暗夜主题](docs/screenshots/demo_a3_starlight.png) | ![Agent Confluo 晴日石榴极简主题](docs/screenshots/demo_k2d_day.png) |
| **分模型速度与诊断（黑胶咖啡猫 · 声波与点击彩蛋气泡）** | **单会话逐轮缓存衰减与轮间间隔放大诊断** |
| ![Agent Confluo 模型用量与诊断图表](docs/screenshots/demo_a4_jazzcat.png) | ![Agent Confluo 单会话逐轮诊断放大弹窗](docs/screenshots/demo_session_zoom.png) |

## 核心特性

### 多平台自动探测与统一汇聚

启动后自动扫描本机已安装的各 Agent 平台日志目录，未安装的平台会在界面中自动隐藏，不展示空白占位卡片。

- **Antigravity**：解析会话日志与元数据摘要，原生提取首字延迟（TTFT）、输出速率、思考内容与工具调用轨迹。
- **Codex**：支持大体积会话滚动日志及 7 天以上 `.jsonl.zst` 压缩归档的流式扫描，兼容找回 `codex-bridge` 临时调用的 GPT 用量（以官方滚动日志优先去重），并直接从本地磁盘读取实时订阅额度（无需联网请求）。
- **Claude Code**：按消息标识对流式分片精确去重，自动区分主会话与子 Agent 支线，并兼容被动状态栏额度记录。
- **Pi**：解析本地会话日志，直接沿用原生的自带密钥费用字段。
- **DSH（DeepSeek Harness）**：只读扫描 `$DSH_HOME/sessions/`（默认 `~/.dsh/sessions/`）中的 JSONL、Zstd 和可选的 `.segments/sessions.sqlite`，按会话去重并排除继承调用。按模型估算 BYOK 费用，无订阅额度条。
- **T3 Code**：通过只读会话映射表精准识别通过 T3 入口发起的会话，按原生与 T3 分流标注，绝不重复计数。

### 严密指标口径与交互诊断

- **统一 Token 统计口径**：严格区分累加型日志（Antigravity、Claude Code、Pi）与包含型日志（Codex），统一计算总消耗（含缓存输入与思考输出），避免跨平台数据失真。
- **真实时间分桶趋势**：支持近 1 小时（按分钟）、近 1 天（按 10 分钟）、近 7 天与近 30 天（按天）的真实分桶，折线对空窗断点诚实呈现，不伪造插值。
- **速度与缓存深度拆解**：将输出速率明确拆分为纯生成速率（OTPS）与端到端速率（E2E）；统计 9 档轮间间隔（30 秒以内至 1 小时以上）与提示词缓存命中率的衰减曲线，并自动排除首轮与上下文压缩轮次。
- **年度活跃与会话下钻**：提供 52 周全年活动热力图（支持按天、按周与累计总量切换）、24 小时吞吐热力图、子 Agent 嵌套展开以及全图表独立放大弹窗。

### 轻量常驻与准实时同步

- **3 秒轻量变更探测**：页面处于前台可见状态时，每 3 秒请求一次约 100 字节的版本接口；仅当本地日志确实产生新调用时才自动拉取最新快照并局部刷新，空闲时零重绘，页面切到后台即暂停检测。
- **常驻低内存流式解析**：全部 4 套 JSONL 解析器均采用分块有界流式读取机制，即使面对超过 600 MB、单行包含超长上下文压缩记录的日志文件，也能在数百毫秒内完成解析且解析峰值堆内存控制在 2 MB 以内。
- **增量 SQLite 本地缓存**：基于文件路径、修改时间与字节大小做增量索引，结合内存单飞并发缓存，避免重复扫描历史日志。

### 零外网依赖与外置主题扩展

- **极简运行时依赖**：Python 3.14+ 零第三方依赖（直接使用内置 `compression.zstd`）；Python 3.10–3.13 安装时仅自动附带轻量 `zstandard` 预编译轮子用于流式解码 Codex 7 天+ `.jsonl.zst` 压缩归档（源码直跑且无 `zstandard` 时也能优雅回退至系统 `zstd` 命令或缓存保留，无需 Node 构建环境）。
- **纯本地静态资源**：前端页面不加载任何外部 CDN、字体或远程脚本，静态样式全部本地内联，并配合服务端动态计算的 SHA-256 内容安全策略（CSP）。
- **无侵入自定义主题**：无需修改源码或执行打包脚本，将壁纸图片与配置文件放入本机主题目录即可扩展个人或团队专属风格，详见 [自定义主题指南](docs/CUSTOM_THEMES.md)。

## 隐私与只读安全设计

Agent Confluo 严格遵循「只读观察、绝不干扰运行中 Agent 平台」的工程原则，完整安全模型可查阅 [SECURITY.md](SECURITY.md)。

1. **第三方目录零副作用**：拒绝跟踪授权目录之外的符号链接；读取第三方 SQLite 数据库时，会先将只读副本拷贝至权限为 `0700` 的隔离临时目录再启用 `PRAGMA query_only=ON` 查询，不会在第三方应用目录中留下锁文件或写事务日志。
2. **零凭证接触**：绝不读取任何身份认证文件、OAuth 令牌、浏览器 Cookie、系统钥匙串或环境变量中的 API 密钥。
3. **无后台额度轮询**：看板不会在后台定时请求任何厂商的额度接口。Codex 订阅额度直接从本地日志读取，全程零网络调用；Antigravity 订阅额度同步**需本机预先安装官方 `agy` 命令行工具**，默认仅在打开页面且距上次同步超过 15 分钟时，或手动点击「同步额度」时触发（也可切换为「活跃 10 分钟」或「仅手动」）。若未安装 `agy`，本地日志统计与图表分析仍可完整运行。
4. **仅限本机回环访问**：服务端拒绝绑定任何非回环网卡地址，并在接口层校验绑定端口一致的 `Host`、同源 `Origin`、`Sec-Fetch-Site` 与自定义请求头，防范跨站与 DNS 重绑定攻击。

## 快速开始

### 环境要求

- 操作系统：macOS、Linux 或 Windows
- Python 3.10 或更高版本（Python 3.14+ 纯标准库零依赖；Python 3.10–3.13 自动附带轻量 `zstandard` 用于解码 Codex `.jsonl.zst` 归档）
- 现代桌面浏览器（Chrome、Safari、Edge 或 Firefox）
- （可选）官方 `agy` 命令行工具：仅在需要同步 Antigravity 订阅剩余额度时使用（需位于 `PATH` 中；未安装不影响本地日志与全部图表分析）

### 一行安装为全局命令（推荐）

使用 `uv` 或 `pipx` 安装后，可在电脑任意目录直接输入 `agent-confluo`（或简写 `confluo`）启动看板，自动读取本机日志并打开 `http://127.0.0.1:7890`：

```bash
# 使用 uv 安装（推荐）
uv tool install git+https://github.com/biubiumoli/agent-confluo

# 或使用 pipx 安装
pipx install git+https://github.com/biubiumoli/agent-confluo

# 任意目录直接启动
agent-confluo
# 或使用简写命令
confluo
```

> 弱网或代理环境下，可直接从 [GitHub Releases](https://github.com/biubiumoli/agent-confluo/releases/latest) 复制对应版本的轻量 `.whl` 链接安装（约 6 MB，免克隆历史截图、无需编译）：`uv tool install <Release .whl 链接>`；后续执行 `confluo update` 也会自动优先拉取 Release `.whl`（回退至版本源码压缩包）并核验版本号生效。

### 一行免安装直接试跑

如果只想快速体验，不希望写入全局环境，可使用 `uvx` 一行命令临时运行：

```bash
uvx --from git+https://github.com/biubiumoli/agent-confluo agent-confluo
```

### 源码克隆运行

```bash
git clone https://github.com/biubiumoli/agent-confluo.git
cd agent-confluo

# 方式一：本地安装为全局命令
pip install -e .
agent-confluo

# 方式二：零安装直接运行模块
python3 -m agent_confluo
```

### 纯演示模式

如果本机尚未产生 Agent 平台运行日志，或希望先用合成数据体验全部图表与主题，可附加 `--demo` 参数（不读取任何本机磁盘日志）：

```bash
agent-confluo --demo
# 或源码目录内运行
python3 -m agent_confluo --demo
```

### 可选：设为开机自启后台常驻（默认不开启）

`Agent Confluo` **默认不会**向系统写入任何开机启动项或后台常驻进程，仅在你主动执行 `confluo` 时前台运行。如果你希望浏览器书签随时秒开 `http://127.0.0.1:7890`、不依赖终端窗口，可以主动执行一条命令开启跨平台本地常驻服务（仍严格仅监听本机回环地址，随时可一键卸载）：

```bash
# 安装并立即启动开机后台常驻（macOS LaunchAgent / Linux systemd --user / Windows 启动项）
confluo service install
# 可选指定端口、缓存目录或外置主题目录（若端口冲突会自动顺延空闲端口并汇报实际地址）：
# confluo service install --port 7890 --cache-dir ~/.cache/agent-confluo --themes-dir ~/.config/agent-confluo/themes

# 查看常驻状态、PID、实际部署端口健康检查与日志路径
confluo service status

# 重启后台服务
confluo service restart

# 停止并彻底卸载开机自启项
confluo service uninstall
```

> 源码克隆运行但未全局安装时，同样可用 `python3 -m agent_confluo service install` / `uninstall`。

### 可选：检查与升级到 GitHub 最新版本（默认关闭自动联网）

Agent Confluo **默认零自动外网请求**，不会在后台私自连接 GitHub。如需跟进仓库更新，可使用以下两种稳妥方式：

- **网页端（本地与自托管云端均支持）**：点击左上角版本号徽章打开「版本与更新检查」弹窗，可随时点击「立即检查」，或手动开启「每天打开检查（本地缓存 24 小时）」；发现新版时显示轻提示徽章并提供升级命令复制，绝不在后台静默拉取或执行代码。
- **终端一键升级**：

```bash
# 仅检查 GitHub 是否有新版本或新提交（不修改本地文件）
confluo update --check

# 自动识别当前安装方式（git / uv tool / pipx / pip）完成升级；若已启用后台常驻服务会自动重启生效
confluo update
```

### 可选：Pi 原生实测计时扩展 & Claude Code 本地 OTLP（零代理、零风控）

Antigravity（原生读取未加密 `conversations/*.db`）、Codex（新版 `item_completed`）与 Oh My Pi（`~/.omp/agent/sessions/`）开箱即得原盘实测 TTFT 与 OTPS。对于原版 Pi 与 Claude Code，在不配置任何插件时会自动展示实测 E2E 速率并采用动态滚动 Theil-Sen 回归（标 `估`）；如果你希望进一步提升实测精度，可选开启以下零代理能力：

- **官方原版 Pi（升级为 100% 实测 TTFT + OTPS）**：
  - 方式 1：安装仓库附带的轻量扩展 [extras/pi-extension/confluo-timing.ts](extras/pi-extension/confluo-timing.ts)（仅在本地 `~/.pi/agent/confluo-timing.jsonl` 记录数字耗时，不碰对话内容与网络）：
    ```bash
    mkdir -p ~/.pi/agent/extensions
    cp extras/pi-extension/confluo-timing.ts ~/.pi/agent/extensions/
    ```
  - 方式 2：若你已安装社区扩展 `pi-tps`，Agent Confluo 会自动读取会话内的 `customType: "tps"` 记录及 `~/.cache/pi-telemetry/` 导出文件，无需额外配置。
- **Claude Code（可选本地回环 OTLP 接收端，提升单轮 `duration_ms` 精度）**：
  - 在保持 Agent Confluo 本地服务运行（默认 `127.0.0.1:7890`）的前提下，按需在终端设置 Claude Code 官方导出变量（仅在本地回环接收 `claude_code.api_request` 耗时数字，绝不做流量代理，绝不存储提示词）：
    ```bash
    export CLAUDE_CODE_ENABLE_TELEMETRY=1
    export OTEL_LOGS_EXPORTER=otlp
    export OTEL_EXPORTER_OTLP_PROTOCOL=http/json
    export OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:7890
    ```

### 可选：手机与跨设备远端访问部署（默认关闭）

Agent Confluo 默认严格仅监听本机回环地址，**零公网暴露**。如果希望在手机或其它电脑上也能查看这台机器的看板数据，我们推荐按是否有自备域名与离线查看需求，选择以下两套自托管方案：

| 方案 | 推荐定位 | 需要域名？ | 电脑关机能看？ | 核心特点 |
| :--- | :--- | :---: | :---: | :--- |
| **方案 A：Tailscale 私有组网** | **无域名 / 3 分钟上手首选** | 不需要 | 不能（需本机在线） | 电脑与手机登录同一 Tailscale 账号即可直连本机看板，自带端到端加密与免费 `*.ts.net` HTTPS，零云端配置且支持实时刷新与额度同步 |
| **方案 B：Cloudflare Workers + KV + Access 私有快照** | **★ 我们的推荐云端自托管方案** | 可选（自定义域名最稳，亦支持免费 `*.workers.dev`） | **能** | 本机后台单向加密增量推送快照至个人 Cloudflare KV，手机/其它电脑经零信任邮箱验证码登录查看；个人免费额度充足、零公网端口暴露、电脑合盖也能随时看 |

#### 方案 A：Tailscale 私有组网（零域名、实时直连）

1. 在电脑与手机端安装 [Tailscale](https://tailscale.com/) 并登录同一个账号。
2. 在本机启动后台常驻服务并通过 `tailscale serve` 暴露给你的私有 Tailnet：

```bash
confluo service install
tailscale serve --bg 7890
```

终端输出的 `https://<你的设备名>.<tailnet>.ts.net` 即可直接在手机浏览器打开（仅你同一 Tailscale 账号下的设备可访问）。

#### 方案 B：Cloudflare Workers + KV + Access 私有快照（★ 我们的推荐云端方案）

项目已内置通用增量推送引擎（`confluo cloud push` / `confluo cloud status`，未配置时完全静默、零外网请求），并在仓库提供了完整的脱敏部署模板与纯 Python 静态瘦身脚本：

- 通用 Worker 源码：[deploy/cloudflare/worker.mjs](deploy/cloudflare/worker.mjs)
- 静态资源瘦身与 ETag/CSP 自动构建脚本：[deploy/cloudflare/build_assets.py](deploy/cloudflare/build_assets.py)
- 配置样例：[deploy/cloudflare/wrangler.jsonc.example](deploy/cloudflare/wrangler.jsonc.example)、[deploy/cloudflare/cloud.json.example](deploy/cloudflare/cloud.json.example)
- 完整分步部署教程：详见 [Cloudflare 私有云端部署指南](deploy/cloudflare/README.md)

> 安全边界：开启方案 B 后，本机仅推送聚合统计 JSON 快照（绝不上传原始对话正文、提示词或本地凭证，并支持在 `cloud.json` 中设置 `"include_titles": false` 脱敏会话标题）；数据完全保存在用户自己的 Cloudflare 账号与 KV 中。

## 命令行参数

| 参数 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `--port` | `7890` | 本地回环服务端口；若目标端口已被占用，会先提示冲突并自动顺延至下一个空闲端口，同时汇报实际部署地址（设为 `0` 时直接由系统分配空闲端口） |
| `--host` | `127.0.0.1` | 绑定地址，仅允许 `127.0.0.1`、`localhost` 或 `::1` |
| `--demo` | 关闭 | 启用 100% 合成的五平台演示数据集，不读取磁盘日志 |
| `--no-open` | 关闭 | 启动后不自动打开系统默认浏览器 |
| `--sync-quota` | 关闭 | 启动时执行一次受冷却保护的 `agy usage --json` 额度同步（需安装官方 `agy` 命令行工具） |
| `--cache-dir` | 用户缓存目录 | 指定本地增量 SQLite 索引与缓存目录，也可通过环境变量 `AGENT_CONFLUO_CACHE_DIR` 配置 |
| `--themes-dir` | 用户配置目录 | 指定外置自定义主题目录，也可通过环境变量 `AGENT_CONFLUO_THEMES_DIR` 配置 |
| `--version` | 无 | 输出当前版本号并退出 |

<details>
<summary>查看各平台默认探测路径与自定义环境变量</summary>

所有日志目录、本地缓存、外置主题与云同步配置路径均支持通过环境变量自定义；安装后台常驻服务（`confluo service install`）时，会自动保留当前终端已设置的非敏感路径覆盖变量（绝不写入任何 Token 或密钥）。

| 项目 | 默认路径 | 自定义环境变量 / 参数 |
| :--- | :--- | :--- |
| Antigravity 日志 | `~/.gemini/antigravity/brain/<会话编号>/.system_generated/logs/transcript.jsonl`、`conversations/*.db`（含 `antigravity-cli`）与元数据摘要库 | `ANTIGRAVITY_HOME`、`GEMINI_CLI_HOME` |
| Codex 日志 | `~/.codex/sessions/` 下的 JSONL 会话文件、`session_index.jsonl` 与 `state_5.sqlite` | `CODEX_HOME` |
| Claude Code 日志 | `~/.claude/{projects,transcripts}/`、`~/.config/claude/projects/` 与 `stats-cache.json` | `CLAUDE_CONFIG_DIR`（支持逗号多路径） |
| Pi / Oh My Pi 日志 | `~/.pi/agent/sessions/`、`~/.omp/agent/sessions/` 与可选 `confluo-timing.jsonl` | `PI_CODING_AGENT_DIR`、`PI_CODING_AGENT_SESSION_DIR`、`OMP_HOME` |
| T3 Code 归因库 | `~/.t3/userdata/statev2.sqlite` 或桌面端应用数据目录（兼容旧版 `state.sqlite`） | `T3CODE_HOME`、`T3_HOME` |
| 本地增量索引缓存 | macOS 与 Linux：`${XDG_CACHE_HOME:-~/.cache}/agent-confluo/index.sqlite`<br>Windows：`%LOCALAPPDATA%\agent-confluo\cache\index.sqlite` | `--cache-dir` 或 `AGENT_CONFLUO_CACHE_DIR` |
| 外置主题默认目录 | macOS 与 Linux：`${XDG_CONFIG_HOME:-~/.config}/agent-confluo/themes/`<br>Windows：`%APPDATA%\agent-confluo\themes\` | `--themes-dir` 或 `AGENT_CONFLUO_THEMES_DIR` |
| 可选云同步配置 | macOS 与 Linux：`${XDG_CONFIG_HOME:-~/.config}/agent-confluo/cloud.json`<br>Windows：`%APPDATA%\agent-confluo\cloud.json` | `AGENT_CONFLUO_CLOUD_CONFIG` |

</details>

## 运行测试

项目内置完整的单元测试套件，所有用例均在隔离的临时合成夹具上运行，不依赖或触碰你的真实日志：

```bash
python3 -m unittest discover -s tests -v
```

测试覆盖全部 5 套平台解析器、流式分片去重、累加与包含型 Token 口径校验、T3 归因与撤销、逐项汇总核对、SQLite 只读隔离与归属校验、演示模式一致性、命令行异常处理以及本地回环安全边界。

## 参与贡献与开源协议

欢迎提交问题反馈或改进建议，请参阅 [贡献指南](CONTRIBUTING.md)。

本项目基于 [MIT 协议](LICENSE) 开源，前端内联样式的第三方许可证声明详见 [THIRD_PARTY_LICENSES.md](THIRD_PARTY_LICENSES.md)。
