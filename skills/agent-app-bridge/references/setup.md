# 接入 VS Code 和 OpenClaw

在运行 VS Code 扩展宿主的机器上运行代理。代理使用 Node.js 22+ 自带模块，默认监听 `127.0.0.1:8765`。Gateway 可以在同机，也可以使用受信任的 HTTPS 地址。

## 1. 开启 OpenClaw HTTP 入口

在 OpenClaw 所在环境按扩展使用的协议开启对应的 HTTP 入口。已有 Gateway 时，让配置生效后再验证。 [Chat Completions](https://docs.openclaw.ai/gateway/openai-http-api) · [Responses API](https://docs.openclaw.ai/gateway/openresponses-http-api)

```bash
# Chat Completions 客户端
openclaw config set gateway.http.endpoints.chatCompletions.enabled true --strict-json

# Responses 客户端
openclaw config set gateway.http.endpoints.responses.enabled true --strict-json
```

Gateway 需要能接受 Bearer 认证。代理通过运行环境中的 `OPENCLAW_GATEWAY_TOKEN` 读取 Gateway 令牌。HTTP 请求以 OpenClaw agent 身份运行，使用该 agent 的模型和工具权限。`OPENCLAW_AGENT_MODEL` 默认 `openclaw/default`，也可设为 `openclaw/<agentId>`。 [OpenClaw HTTP 认证与路由](https://docs.openclaw.ai/gateway/openai-http-api)

## 2. 启动代理

在 `agent-app-bridge` 目录中执行。把 Gateway 令牌注入当前终端的环境，再运行以下命令。`OPENCLAW_GATEWAY_URL` 默认为 `http://127.0.0.1:18789`，也支持带 `/v1` 的 API Base URL。使用反向代理子路径时，例如 `https://gateway.example.com/openclaw/v1`，该子路径会保留。`OPENCLAW_PROXY_PORT` 可修改本地端口。

```bash
export OPENCLAW_PROXY_API_KEY="$(node -e 'console.log(require("node:crypto").randomBytes(32).toString("base64url"))')"
node scripts/proxy.mjs
```

代理使用独立的 API Key。可以通过 `OPENCLAW_PROXY_MODEL` 设置 VS Code 看到的模型名，例如 `openclaw-local`，默认与 `OPENCLAW_AGENT_MODEL` 相同。代理会将请求里的模型名映射到配置的 OpenClaw agent。

## 3. 配置 VS Code 助理

在扩展的模型提供商设置中选 **OpenAI Compatible** 或等效的自定义提供商。

| 设置 | 默认值 |
| --- | --- |
| Base URL | `http://127.0.0.1:8765/v1` |
| API Key | `OPENCLAW_PROXY_API_KEY` 的值 |
| 模型名 | `openclaw/default`，或配置的 `OPENCLAW_PROXY_MODEL` |

如果配置项要求完整接口地址，用 `http://127.0.0.1:8765/v1/chat/completions`，Responses 客户端使用 `/v1/responses`。如果扩展自动添加 `/v1`，设置根地址。使用 Remote SSH 或 Dev Container 时，`127.0.0.1` 指向发送请求的进程所在环境。 [VS Code 扩展宿主](https://code.visualstudio.com/api/advanced-topics/extension-host)

从 [API 示例](api.md) 开始联调。配置成功后，在扩展里发 `请只回复“连接成功”`，验证响应。只支持 Anthropic `/v1/messages`、固定厂商地址或专有协议的扩展，需要根据它的实际设置和接口另做适配。
