# magpie-robin2api

将 [VVVVVVVILK/Robin2API](https://github.com/VVVVVVVILK/Robin2API) 打包为原生零依赖的 **Magpie / OpenCode Provider 插件**（纯 ESM，基于 `node:http2` 直连 Google Gemini Robin gRPC 协议），全面支持 **Magpie 桌面端** 与 **Magpie Web 端（远程服务器 / Docker / 浏览器）** 登录 Google 账号。

> **重要合规提示**：本项目基于开源项目 `Robin2API`（MIT License）移植，仅限个人学习与技术研究使用，严禁用于任何商业售卖、API 转售、公开/收费共享池或违反上游平台服务条款与法律法规的用途。

---

## 核心特性

- **零外部依赖、零外部二进制**：直接运行在 Magpie 的 Bun 插件宿主中，通过 `node:http2` 原生实现 `RobinService` HTTP/2 gRPC 协议、Protobuf 编解码与 5 字节长度前缀分帧。
- **全面支持 Magpie 桌面端 & Web 端登录 Google 账号**：
  1. **浏览器自动回调 / 支持 Web 端粘贴回调（推荐）**：本地自动回调完成；在 `magpie web` / Docker / 远程服务器访问时，Magpie 自动显示「粘贴回调链接」输入框，将浏览器最终跳转的 `http://127.0.0.1:...` 地址粘回即可完成授权。
  2. **Magpie Web / 无头环境手动粘贴回调链接**：无需监听本地任何端口，直接在 Magpie Web 端展示 Google OAuth 链接与回调粘贴框，复制 `http://127.0.0.1:18765/?code=...` 粘贴提交即可完成登录。
  3. **导入已有账号**：支持直接粘贴 Google `refresh_token` 或 Robin2API 导出的账号 JSON。
- **深度集成 Magpie 原生能力**：
  - **多账号与智能路由**：在 Magpie 中添加多个 Google 账号，直接享受 Magpie 的多账号轮询、账号独立代理、429 自动故障切换、OpenAI / Anthropic Messages / Responses 协议转换（可直接接入 Claude Code、Codex、OpenCode 等）。
  - **实时订阅与配额卡片（`auth.usage`）**：自动调用 `GetUserStatus` 识别订阅档位（Free / Google AI Plus / Pro / Ultra / Ultra Pro）并调用 `GetUsageInfo` 获取实时额度窗口与重置时间，同时合并生成响应字段 `20/29/33` 的被动额度。
  - **按档位动态模型目录（`provider.models`）**：自动按账号档位过滤模型，也可在设置中开启「显示全部 Robin 模型」。
- **完整保留 Robin2API 引擎能力**：
  - 文本围栏流式工具调用切分器（`Splitter`）、`<tool_call>`/JSON 兜底提取、宽松 JSON 修复、`[Caller tool result]` 幻觉拦截与格式错误单次自动纠偏重试
  - 结构化输出（`response_format`: `json_object` / `json_schema`）
  - 多模态图片输入（`data:image/(png|jpeg|webp);base64,...` 及带 SSRF 防护的远程下载）与 `push.clients6.google.com` 断点续传上传 + LRU Blob 缓存
  - 随机 HMAC 隔离的单写租约多轮 `1014` 前缀续聊缓存
  - 思考强度映射（`X-Magpie-Effort` / `reasoning_effort` / `reasoning.effort` / `thinking_level`）

---

## 安装指南

### 方式一：命令行一键安装（推荐）

```sh
magpie plugin add github:jzc23/magpie-robin2api
```

### 方式二：在 Magpie 桌面端或 Web 端界面安装

1. 打开 Magpie 桌面端或 `magpie web` 页面
2. 进入左侧 **Plugins（插件）** → **Add / Install（安装插件）**
3. 输入仓库地址：`github:jzc23/magpie-robin2api` 并确认安装
4. （可选）仓库已添加 `magpie-plugin` 标签，也可在 **Plugins → Discover → Unofficial, on GitHub** 中搜索 `magpie-robin2api` 直接点击安装

### 方式三：本地目录安装

```sh
git clone https://github.com/jzc23/magpie-robin2api.git
magpie plugin add ./magpie-robin2api
```

---

## 登录 Google 账号

### 在 Magpie Web 端（`magpie web` / Docker / 远程服务器）登录

1. 在 Magpie Web 界面进入 **Providers（供应商）** → **Add Provider（添加供应商）** → **From plugins（来自插件）** → 选择 **Gemini (Robin)**。
2. 选择以下任一登录方式：
   - **方式 A（推荐，最稳定，无需本地端口）**：选择 **「使用 Google 账号登录（Magpie Web / 无头环境手动粘贴回调链接）」**
     1. 点击页面给出的 Google 授权链接，在你的浏览器中登录 Google 账号并同意授权；
     2. 授权完成后，浏览器会跳转到 `http://127.0.0.1:18765/?state=...&code=...`（页面提示“无法访问此网站”属于**正常现象**）；
     3. 复制浏览器地址栏中的**完整 URL**，粘贴回 Magpie Web 页面的输入框并提交即可完成登录。
   - **方式 B（自动回调 + Web 端粘贴回调）**：选择 **「使用 Google 账号登录（浏览器自动回调 / 支持 Web 端粘贴回调）」**
     1. 若浏览器与 Magpie 运行在同一台机器，授权后会自动完成；
     2. 若浏览器与 `magpie web` 不在同一台机器，授权后浏览器跳转到 `http://127.0.0.1:<随机端口>/?...` 时，复制该完整 URL 粘贴到 Magpie Web 页面的回调输入框中即可完成。
   - **方式 C（迁移已有账号）**：选择 **「导入已有账号（Google Refresh Token 或 Robin2API JSON）」**，粘贴 `refresh_token` 或 Robin2API 导出的 JSON 即可导入。

### 在命令行登录

```sh
magpie plugin login robin
```

> 登录成功后，插件会自动确认主服务条款（`AcceptTermsOfService`）并探测订阅档位。若需使用代理，请直接在 Magpie 的 **Providers → Gemini (Robin)** 或全局代理设置中配置。

---

## 可用模型（Provider ID：`robin`）

| 模型 ID | 名称 | 上下文 | 最大输出 | 思考/推理 | 默认档位要求 |
| --- | --- | --- | --- | --- | --- |
| `robin/gemini-auto` | Gemini Auto | 128K | 8K | 否 | 全部档位 |
| `robin/gemini-hydrogen` | Gemini Hydrogen | 512K | 16K | 是 | 全部档位 |
| `robin/gemini-flash-lite` | Gemini Flash Lite | 128K | 8K | 是 | 全部档位 |
| `robin/gemini-neon` | Gemini Neon | 512K | 16K | 是 | Plus / Pro / Ultra |
| `robin/gemini-carbon` | Gemini Carbon | 512K | 16K | 是 | Pro / Ultra |

## 插件开关（Magpie Provider 编辑器）

- **显示全部 Robin 模型 (`all-models`)**：忽略订阅档位过滤，始终显示全部 5 个模型。
- **关闭多轮前缀缓存 (`disable-prefix-cache`)**：关闭 1014 续聊游标复用，每轮发送完整历史。
- **启用 Robin 原生搜索 (`native-search`)**：在纯文本轮次启用 Robin 内置搜索通道（含图片附件时自动关闭）。

## 可选环境变量

| 变量名 | 说明 |
| --- | --- |
| `ROBIN_OAUTH_CLIENT_ID` | 可选，覆盖内置 Google OAuth Client ID |
| `ROBIN_OAUTH_CLIENT_SECRET` | 可选，覆盖内置 Google OAuth Client Secret |

## 测试

```sh
bun test
```

## 许可证与致谢

- 原项目：[VVVVVVVILK/Robin2API](https://github.com/VVVVVVVILK/Robin2API)（Copyright © 2026 VILK, MIT License）
- 本项目遵循 MIT License。
