# 自定义主题与外置风格扩展指南

简体中文 | [English](CUSTOM_THEMES.en.md)

Agent Confluo 支持在开源主仓库之外加载本地自定义主题包，无需编写构建脚本、无需手动转换 Base64，也无需修改任何源码。你可以将个人壁纸、专属配色或私有主题包存放在独立目录中，与开源主仓库完全解耦。

## 1. 存放目录

看板会自动扫描以下本地目录。新增或修改主题文件后无需重启服务，刷新浏览器页面即可生效。

| 操作系统 | 默认目录 | 覆盖方式 |
| :--- | :--- | :--- |
| macOS 与 Linux | `~/.config/agent-confluo/themes/`（支持 `$XDG_CONFIG_HOME`） | 环境变量 `AGENT_CONFLUO_THEMES_DIR` 或命令行 `--themes-dir` |
| Windows | `%APPDATA%\agent-confluo\themes\` | 环境变量 `AGENT_CONFLUO_THEMES_DIR` 或命令行 `--themes-dir` |

> 提示：如果你把个人主题单独保存在一个私有 Git 仓库中，只需将环境变量 `AGENT_CONFLUO_THEMES_DIR` 指向该仓库目录，或在启动时传入 `--themes-dir <仓库目录>` 即可。出于安全考虑，主题目录内部不支持符号链接，请直接传入真实目录路径。

## 2. 快速上手：4 行配置挂载一张壁纸

在默认主题目录下新建一个文件夹（例如 `my-sunset`），放入一张背景图片（支持 WebP、JPEG 或 PNG）和一份 `theme.json` 配置文件：

```text
~/.config/agent-confluo/themes/
└── my-sunset/
    ├── theme.json
    └── bg.webp
```

`theme.json` 最小示例（未填写的配色与对比度参数会自动继承符合 WCAG AA 标准的日夜预设）：

```json
{
  "id": "my_sunset",
  "name": "落日余晖",
  "mode": "day",
  "bg": "bg.webp"
}
```

刷新看板网页，切换到顶部「艺术」分组即可看到「落日余晖」，并自动支持 0% 至 100% 卡片透明度调节以及背景铺满或原比例适配。

## 3. 完整配置规范

外置主题支持两种封装形式：

1. **文件夹主题包（推荐）**：在 `<主题目录>/<主题文件夹>/` 中放置 `theme.json` 与同目录下的本地图片（PNG、JPEG 或 WebP，单图不超过 12 MB）。
2. **单文件便携 JSON（适合备份或跨设备同步）**：直接放置 `<主题目录>/<主题名>.json`，背景图与贴纸可填写内联 Data URL（格式为 `data:image/webp;base64,<编码数据>`，同样支持 `png` 与 `jpeg`），也可省略图片以制作纯色极简主题。

### 字段说明

| 字段 | 必填 | 说明 |
| :--- | :---: | :--- |
| `id` | 否 | 唯一标识，默认取目录名或文件名；仅允许英文字母、数字、下划线与连字符，最长 32 字符 |
| `name` | 是 | 顶部主题栏按钮显示名称，建议 2 至 6 字，最长 24 字符 |
| `nameEn` | 否 | 英文界面下显示的可选英文名称，最长 32 字符；不填时沿用 `name` |
| `mode` | 否 | `"day"`（日间浅底深字）或 `"night"`（暗夜深底浅字），默认 `"day"`，决定默认高对比度配色与半透明卡片可读性光晕 |
| `grp` | 否 | 所属分组，支持 `"art"`（艺术）、`"day"`（日间）或 `"night"`（暗夜）；有背景图时默认 `"art"`，无背景图时默认跟随 `mode` |
| `tip` | 否 | 鼠标悬停主题按钮时显示的简介文字，最长 120 字符 |
| `tipEn` | 否 | 英文界面下显示的可选英文简介，最长 160 字符 |
| `bg` 或 `bgImage` | 否 | 相对路径图片（如 `"bg.webp"`）或 PNG、JPEG、WebP 的内联 Data URL |
| `bgOverlays` | 否 | 可选背景像素锁定微动叠层数组（最多 6 项），支持静态或透明动态 WebP / PNG；每项声明 `src` 与相对原图宽高的归一化坐标 `x`、`y`、`w`、`h`（保留 6 位小数）及可选 `opacity`、`desktopOnly`，在铺满/原比例与任意窗口缩放下均与底图像素级对齐 |
| `effect` | 否 | 可选纯 CSS 氛围动效，支持 `"none"`（无）、`"snow"`（落雪）、`"bubbles"`（气泡）、`"jellyfish"`（气泡+上浮发光水母）、`"stars"`（星光）、`"dandelions"`（蒲公英）、`"butterflies"`（蝴蝶）或 `"feathers"`（水彩飘羽），默认 `"none"` |
| `motif` | 否 | 可选沉浸式矢量装饰套件，支持 `"cat"`、`"pastel"`、`"star"`、`"lofi"`、`"prince"`、`"whale"`、`"forest"`、`"dream"`、`"totoro"` 或 `"winter"`；启用后自动配置配套的卡片底层绘本水印、章节分割饰线、长幅卡片边饰以及空档标题区主题线纹 |
| `colors` | 否 | 按需覆盖默认配色参数，仅允许合法的十六进制色值或 `rgb()`、`rgba()` 颜色函数 |
| `stickers` | 否 | 卡片外沿与内部留白区装饰贴纸，按安全槽位声明图片、坐标及可选点击交互主角类型（`pet`） |

### 常用配色参数示例

```json
"colors": {
  "bg": "#faf6ef",
  "sfHex": "#fffdf9",
  "ink": "#382c24",
  "ink2": "#665549",
  "ink3": "#8c7a6b",
  "c": "#3a87b8",
  "cTx": "#246691",
  "a": "#df7a57",
  "aTx": "#b55233",
  "r": "#a56cc1",
  "rTx": "#7d4599",
  "g": "#52a37a",
  "gTx": "#2f7a55",
  "w": "#d9922b",
  "wTx": "#a46610",
  "actCol": "#df7a57"
}
```

- `c`、`a`、`r`、`g`、`w` 分别对应 Codex、Antigravity、Claude Code、Pi 与告警高亮的主色；带 `Tx` 后缀的参数为对应的高对比度文字色。
- 仅修改 `sfHex` 时，系统会自动按当前日夜模式的不透明度生成卡片半透明底色。

## 4. 图片构图与贴纸槽位指南

### 背景图推荐规格

- **画幅与体积**：建议使用 16:9 或 16:10 横版构图（`1920×1080` 至 `2880×1800`），导出为质量 82 至 88 的 WebP 格式，体积控制在 300 KB 至 1.5 MB 之间。
- **构图留白原则**：看板主体卡片居中占视口宽度约 68% 至 85%。建议将插画主体（人物、建筑、动物或花卉）布置在画面左右两侧外缘 15% 至 20% 区域或四角，画面中央保持柔和的纯色、天空或渐变留白，确保数据阅读清晰无干扰。

### 贴纸配置示例

贴纸图片建议使用带透明通道的 PNG 或 WebP：

```json
{
  "id": "matcha_garden",
  "name": "抹茶庭院",
  "mode": "day",
  "tip": "柔和日式水彩留白，竹影青苔与风铃",
  "bg": "bg.webp",
  "motif": "forest",
  "stickers": {
    "qo": [{ "src": "stickers/windbell.png", "top": -20, "leftPct": 68, "height": 38, "rotate": -4, "pet": "forest" }],
    "ac": [{ "src": "stickers/teacup.png", "bottom": -12, "left": 36, "height": 30 }],
    "mo": [{ "src": "stickers/leaf.png", "height": 28 }],
    "sessFoot": [{ "src": "stickers/moss.png", "height": 30, "pet": "garden" }]
  }
}
```

可用贴纸槽位说明：

- **卡片外沿槽位**：
  - `qo`：订阅额度卡片外沿
  - `ac`：Token 活动热力图卡片外沿
  - `ov`：核心 KPI 总览卡片外沿
  - `pl`：平台对比卡片外沿
  - `mo`：分模型用量卡片右上角内联图标（仅需填写 `src` 与 `height`）
  - `dg`：诊断图表区卡片外沿
  - `se`：单会话明细卡片外沿
- **卡片内部留白槽位**（仅在大屏宽口留白处安全嵌入，空间不足时自动避让隐藏）：
  - `ovMid`：总览 KPI 标题栏右侧留白区
  - `modMid`：分模型用量标题栏留白区
  - `sessFoot`：会话列表底部页脚留白区
  - `actMid` / `verMid` / `sessMid`：年度热力图、诊断区及会话区标题栏中部可选留白区（若未放置贴纸且主题启用了 `motif`，宽屏留白区会自动渲染对应风格的星座、声波、藤蔓等极细线性装饰）

每张贴纸支持以下属性：`src`（图片路径或 Data URL）、`height`（16 至 96 像素）、`top` / `bottom` / `left` / `right`（-64 至 240 像素）、`leftPct`（2 至 98 百分比横向定位）、`rotate`（-45 至 45 度）、`opacity`（0.15 至 1.0）、`flipX`、`flipY`、`centerX`、`desktopOnly`（除 `mo` 外默认 `true`，窄屏下自动隐藏），以及可选交互属性 `pet`（支持 `"cat"`、`"sleep"`、`"yarn"`、`"garden"`、`"butterfly"`、`"star"`、`"vinyl"`、`"coffee"`、`"prince"`、`"rose"`、`"whale"`、`"forest"`、`"dream"`、`"totoro"`、`"snow"`、`"cottage"`；建议每套主题仅精选 3 至 4 枚主角贴纸开启点击彩蛋气泡与轻粒子特效，以保持视觉层次与清爽观感）。

## 5. 安全与隐私约束

- 服务端通过文件头魔数严格校验图片格式，仅放行 PNG、JPEG 与 WebP，拒绝 SVG 与 HTML 以杜绝脚本注入风险。
- 所有贴纸均由前端通过安全 DOM 属性逐项创建，绝不拼接或执行主题配置中的原始 HTML 与 CSS 片段。
- 严格禁止目录穿越与符号链接，所有本地主题图片仅经由本机同源接口 `/api/themes/asset/<主题标识>/<文件名>` 返回，始终保持零外网请求与严格 SHA-256 内容安全策略。
