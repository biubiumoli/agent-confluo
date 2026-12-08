# Cloudflare Workers 私有云端快照部署模板（推荐方案）

简体中文 | [English](README.en.md)

本目录提供 **Agent Confluo 私有云端快照**的完整脱敏参考模板，即「**本机单向增量推送 → Cloudflare Workers + KV + Zero Trust Access → 手机 / 其它电脑只读查看**」方案：

- **电脑关机也能看**：快照保存在你自己的 Cloudflare Workers KV 中，无需让电脑 24 小时开机，也无需暴露任何本机公网端口。
- **极省 KV 写入额度（每次同步仅 1–2 次写入）**：Cloudflare KV 免费档包含每日 `100,000` 次读取与 **`1,000` 次写入**（UTC 00:00 / 北京时间早上 08:00 重置）。同步引擎会将全部时间窗切片与会话轮次打包成最多 2 个二进制索引包（`pack:snaps` 与 `pack:turns`），Worker 仅解析约 1 KB 偏移索引即可零拷贝切片返回；配合默认 `600s`（10 分钟）增量同步间隔，即使全天连续使用 Agent 16 小时也仅消耗约 15%–20% 的免费写入额度，空闲时 0 写入。
- **零信任双重保护**：网页访问走 Cloudflare Access 邮箱一次性验证码（OTP）；机器推送接口同时校验 Access Service Token 与定时安全比对的 `CONFLUO_SYNC_TOKEN`。
- **精简高速加载**：[build_assets.py](build_assets.py) 自动将前端内置的 73 张图片拆分为带内容哈希的独立静态资源（1 年强缓存），HTML 体积从约 6.7 MB 降至约 600 KB，配合强 `ETag / 304` 刷新秒开。
- **有无域名皆可用**：推荐绑定托管在 Cloudflare DNS 下的自定义域名（国内外网络最稳定）；若没有域名，也可直接使用免费 `*.workers.dev` 子域名并在 Cloudflare 后台一键开启 **Access for `workers.dev`**。

---

## 目录文件说明

| 文件 | 用途 |
| :--- | :--- |
| [worker.mjs](worker.mjs) | 通用私有 Worker（Access RS256 JWT 验签、KV 零解析流式读取、静态资源缓存与 ETag/CSP 控制） |
| [build_assets.py](build_assets.py) | 纯 Python 标准库构建脚本：生成精简静态产物 `dist/` 并自动计算 `HTML_ETAG`、`THEMES_ETAG` 与 `HTML_CSP` |
| [wrangler.jsonc.example](wrangler.jsonc.example) | Wrangler 配置模板（复制为 `wrangler.jsonc` 使用，已在 `.gitignore` 中排除） |
| [cloud.json.example](cloud.json.example) | 本机推送配置模板（放到 `~/.config/agent-confluo/cloud.json`，权限设为 `0600`） |

---

## 部署步骤

### 第 1 步：在 Cloudflare 创建 KV 与 Zero Trust Access

1. 登录 [Cloudflare Dashboard](https://dash.cloudflare.com)，创建或确认已开通 Zero Trust（Free 计划支持最多 50 名用户），记下你的 Team Domain（形如 `https://<your-team>.cloudflareaccess.com`）。
2. 在 **Storage & Databases → Workers KV** 创建一个 KV Namespace（例如 `confluo-cloud-snapshots`），记下它的 `Namespace ID`。
3. 在 **Zero Trust → Access → Service Auth → Service Tokens** 创建一个 Service Token（例如 `confluo-pusher`），保存 `Client ID` 和 `Client Secret`。
4. 在 **Zero Trust → Access → Applications** 创建一个 Self-hosted Application 保护你的访问域名（或在部署完 Worker 后直接在 Worker 的 **Settings → Domains & Routes → `workers.dev`** 中点击 **Enable Cloudflare Access**），配置两条策略：
   - **Allow 策略（浏览器访问）**：`Include → Emails → 你的个人邮箱`（使用 Email One-Time PIN，可设 30 天会话有效期）；
   - **Service Auth 策略（本机推送）**：`Include → Service Token → 刚才创建的 confluo-pusher`。
   - 保存后记下该应用的 **Application Audience (AUD) Tag**。

### 第 2 步：准备配置并打包精简静态资源

```bash
cd deploy/cloudflare
cp wrangler.jsonc.example wrangler.jsonc
```

编辑 `deploy/cloudflare/wrangler.jsonc`，填入你的：
- `kv_namespaces[0].id`（KV Namespace ID）
- `vars.ACCESS_TEAM_DOMAIN`、`vars.ACCESS_AUD`、`vars.ALLOWED_EMAIL`、`vars.ALLOWED_HOST`、`vars.ALLOWED_SERVICE_CLIENT_ID`
- 若使用自定义域名，取消 `routes` 注释并将 `workers_dev` 设为 `false`。

然后运行打包脚本（自动生成 `dist/` 并把最新的 `HTML_ETAG`、`THEMES_ETAG`、`HTML_CSP` 写回 `wrangler.jsonc`）：

```bash
# 从仓库根目录执行（默认只打包内置主题）
python3 deploy/cloudflare/build_assets.py \
  --write-wrangler deploy/cloudflare/wrangler.jsonc

# 如果还希望把本机外置自定义主题一并部署到你自己的私有 Worker，可附加 --themes-dir：
# python3 deploy/cloudflare/build_assets.py \
#   --themes-dir ~/.config/agent-confluo/themes \
#   --write-wrangler deploy/cloudflare/wrangler.jsonc
```

### 第 3 步：部署 Worker 并写入同步密钥

```bash
cd deploy/cloudflare

# 生成一段高强度随机密钥（例如 32 字节 hex），同时留作下一步 cloud.json 的 sync_token
python3 -c "import secrets; print(secrets.token_hex(32))"

# 将密钥作为 Cloudflare Worker Secret 写入（不会落盘到配置文件）
npx wrangler secret put CONFLUO_SYNC_TOKEN

# 部署 Worker 与静态资源
npx wrangler deploy
```

### 第 4 步：在本机配置 `cloud.json` 并启用自动推送

将 [cloud.json.example](cloud.json.example) 复制到本机私有配置路径（不在任何 Git 仓库中）：

```bash
mkdir -p ~/.config/agent-confluo
cp deploy/cloudflare/cloud.json.example ~/.config/agent-confluo/cloud.json
chmod 600 ~/.config/agent-confluo/cloud.json
```

编辑 `~/.config/agent-confluo/cloud.json`：
- `endpoint`：填 `https://<你的域名>/api/cloud/push`（仅允许 `https://`，拒绝明文 HTTP 与重定向）
- `sync_token`：填第 3 步生成的随机密钥
- `cf_access_client_id` / `cf_access_client_secret`：填第 1 步创建的 Service Token
- `include_titles`：若希望隐藏会话标题与工作目录路径，可设为 `false`

验证首次推送并启动本机后台自动同步：

```bash
# 手动触发一次全量快照推送并查看结果
confluo cloud push

# 查看云端同步配置状态
confluo cloud status

# 如果已安装本地常驻后台服务，重启即可自动开启定时增量推送（无变更自动跳过）
confluo service restart
```

完成后，在手机或其它电脑浏览器打开你的域名，输入邮箱一次性验证码登录，即可随时查看看板数据。后续若更新了前端页面，只需重新运行第 2 步的 `build_assets.py` 和 `npx wrangler deploy` 即可增量发布。
