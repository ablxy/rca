---
name: agent-app-bridge
description: 把 VS Code 第三方 AI 助理的 OpenAI 兼容 API 请求通过本地反向代理接入 OpenClaw Gateway。用于配置助理的自定义 Base URL、映射 OpenClaw agent，以及验证普通响应和流式响应。
---

# 用 OpenClaw 作为 VS Code 助理的后端

请求方向是 VS Code 助理 → 本地 HTTP 代理 → OpenClaw Gateway。代理使用配置指定的 OpenClaw agent，并直接传输上游的 JSON 响应和 SSE 流。

1. 查看[接入说明](references/setup.md)，启用所需的 OpenClaw HTTP 接口。已有 OpenClaw Gateway 时，沿用它的地址和授权方式，由代理持有 Gateway 的 Bearer 令牌。
2. 启动 `node scripts/proxy.mjs`，为 VS Code 扩展设置独立的代理 API Key、代理 Base URL 和模型名。扩展需提供 OpenAI 兼容的自定义提供商设置。遇到专有协议时，先确认扩展实际的接口格式和可配置项。
3. 使用 [API 示例](references/api.md) 验证模型列表和流式请求，再从 VS Code 助理发一条只需文本回复的测试消息。代理的模型列表由本地配置生成，生成请求成功后才能确认 Gateway 连通。

代理按配置改写请求的 `model`，并保留客户端的消息、工具参数和流式标记。OpenClaw Gateway 的权限和工具设置决定该 agent 的行为。
