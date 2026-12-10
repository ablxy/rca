# API 调用示例

代理默认根地址为 `http://127.0.0.1:8765`。每个请求使用 `Authorization: Bearer <OPENCLAW_PROXY_API_KEY>`。

| 接口 | 行为 |
| --- | --- |
| `GET /v1/models` | 返回在代理中配置的一个模型 ID |
| `GET /v1/models/{id}` | 查询该模型。ID 中的 `/` 可以编码为 `%2F` |
| `POST /v1/chat/completions` | 转发到 OpenClaw Chat Completions。`stream:true` 时转发 SSE |
| `POST /v1/responses` | 转发到 OpenClaw Responses。该接口需单独启用 |

生成请求使用未压缩的 UTF-8 JSON。代理使用 `OPENCLAW_AGENT_MODEL` 改写 `model`，其余 JSON 字段保持原语义。客户端工具、对话状态和参数的支持范围由 OpenClaw 对应接口决定。 [Chat Completions](https://docs.openclaw.ai/gateway/openai-http-api) · [Responses API](https://docs.openclaw.ai/gateway/openresponses-http-api)

## 测试代理

以下命令默认代理和调用方在同一环境。自定义代理端口或模型名后，相应替换地址或 `model`。

```bash
curl -q --noproxy 127.0.0.1 -fsS \
  -H "Authorization: Bearer $OPENCLAW_PROXY_API_KEY" \
  http://127.0.0.1:8765/v1/models

curl -q --noproxy 127.0.0.1 -fsSN \
  -H "Authorization: Bearer $OPENCLAW_PROXY_API_KEY" \
  -H 'Content-Type: application/json' \
  --data-binary '{"model":"openclaw/default","stream":true,"messages":[{"role":"user","content":"请只回复：连接成功。"}]}' \
  http://127.0.0.1:8765/v1/chat/completions
```

代理转发 Gateway 的 JSON 和 SSE 事件。如果上游返回 HTML 登录页或纯文本错误，代理返回 SDK 可解析的 JSON 错误，错误码为 `invalid_upstream_response`。若代理返回 `401 invalid_api_key`，检查 VS Code 配的代理 Key。若返回 `404 model_not_found`，检查扩展提交的模型名。若 Gateway 返回 `404`，检查对应 HTTP 入口是否开启。若生成请求无法连接，检查 Gateway 地址、服务状态和 Gateway 令牌。
