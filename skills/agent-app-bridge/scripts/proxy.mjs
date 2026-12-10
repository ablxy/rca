import { timingSafeEqual } from 'node:crypto';
import http from 'node:http';
import https from 'node:https';
import { pipeline } from 'node:stream/promises';

const bodyLimit = 20 * 1024 * 1024;
const upstreamIdleTimeout = 300_000;
const loopbackHosts = new Set(['localhost', '127.0.0.1', '[::1]']);
const generationPaths = new Set(['/v1/chat/completions', '/v1/responses']);
const responseHeaders = ['content-type', 'content-length', 'content-encoding', 'retry-after', 'x-request-id'];

class ProxyError extends Error {
  constructor(status, message, code = null) {
    super(message);
    this.status = status;
    this.code = code;
  }
}

function loadConfig(env) {
  const gateway = new URL(env.OPENCLAW_GATEWAY_URL ?? 'http://127.0.0.1:18789');
  const gatewayIsLocal = loopbackHosts.has(gateway.hostname);
  if (gateway.username || gateway.password || gateway.search || gateway.hash ||
      (gateway.protocol !== 'https:' && !(gateway.protocol === 'http:' && gatewayIsLocal))) {
    throw new Error('OPENCLAW_GATEWAY_URL must use HTTPS or loopback HTTP, without credentials, query or fragment.');
  }

  const gatewayToken = env.OPENCLAW_GATEWAY_TOKEN ?? '';
  const proxyKey = env.OPENCLAW_PROXY_API_KEY ?? '';
  if (!/^[\x21-\x7e]+$/.test(gatewayToken)) {
    throw new Error('Set OPENCLAW_GATEWAY_TOKEN to the Gateway bearer token.');
  }
  if (!/^[A-Za-z0-9._~-]{32,256}$/.test(proxyKey) || proxyKey === gatewayToken) {
    throw new Error('Set OPENCLAW_PROXY_API_KEY to a separate URL-safe random key of at least 32 characters.');
  }

  const port = Number(env.OPENCLAW_PROXY_PORT ?? 8765);
  if (!Number.isInteger(port) || port < 1 || port > 65535) {
    throw new Error('OPENCLAW_PROXY_PORT must be an integer between 1 and 65535.');
  }
  if (gatewayIsLocal && gateway.protocol === 'http:' && Number(gateway.port || 80) === port) {
    throw new Error('The proxy port must differ from the OpenClaw Gateway port.');
  }

  const agentModel = env.OPENCLAW_AGENT_MODEL ?? 'openclaw/default';
  const clientModel = env.OPENCLAW_PROXY_MODEL ?? agentModel;
  if (!/^openclaw(?:\/[A-Za-z0-9_-]+)?$/.test(agentModel)) {
    throw new Error('OPENCLAW_AGENT_MODEL must be openclaw/default or openclaw/<agentId>.');
  }
  if (!/^[A-Za-z0-9_.:@/-]{1,128}$/.test(clientModel)) {
    throw new Error('OPENCLAW_PROXY_MODEL must be a valid model ID of up to 128 characters.');
  }

  return { gateway, gatewayToken, proxyKey, port, agentModel, clientModel };
}

function sendJson(response, status, payload) {
  const body = JSON.stringify(payload);
  response.writeHead(status, {
    'Content-Type': 'application/json; charset=utf-8',
    'Content-Length': Buffer.byteLength(body),
    'Cache-Control': 'no-store',
  });
  response.end(body);
}

async function readPayload(request) {
  const type = request.headers['content-type']?.split(';', 1)[0].trim().toLowerCase();
  const encoding = request.headers['content-encoding'];
  if (type !== 'application/json' || (encoding && encoding.toLowerCase() !== 'identity')) {
    throw new ProxyError(415, 'Send an uncompressed application/json request body.');
  }
  if (Number(request.headers['content-length']) > bodyLimit) {
    throw new ProxyError(413, 'The request body exceeds 20 MiB.');
  }

  const chunks = [];
  let size = 0;
  for await (const chunk of request.iterator({ destroyOnReturn: false })) {
    size += chunk.length;
    if (size > bodyLimit) {
      throw new ProxyError(413, 'The request body exceeds 20 MiB.');
    }
    chunks.push(chunk);
  }

  let payload;
  try {
    payload = JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(Buffer.concat(chunks, size)));
  } catch {
    throw new ProxyError(400, 'The request body must be valid UTF-8 JSON.');
  }
  if (payload === null || typeof payload !== 'object' || Array.isArray(payload)) {
    throw new ProxyError(400, 'The request body must be a JSON object.');
  }
  return payload;
}

function requestGateway(url, token, body, signal) {
  const transport = url.protocol === 'https:' ? https : http;
  return new Promise((resolve, reject) => {
    const upstream = transport.request(url, {
      method: 'POST',
      signal,
      headers: {
        'Authorization': `Bearer ${token}`,
        'Content-Type': 'application/json',
        'Content-Length': body.length,
        'Accept': 'application/json, text/event-stream',
        'Accept-Encoding': 'identity',
      },
    }, resolve);
    upstream.on('error', reject);
    upstream.setTimeout(upstreamIdleTimeout, () => {
      upstream.destroy(new ProxyError(504, 'The OpenClaw Gateway timed out.', 'upstream_timeout'));
    });
    upstream.end(body);
  });
}

async function relay(response, path, payload, config) {
  const body = Buffer.from(JSON.stringify({ ...payload, model: config.agentModel }));
  if (body.length > bodyLimit) {
    throw new ProxyError(413, 'The rewritten request exceeds 20 MiB.');
  }

  const url = new URL(config.gateway);
  const gatewayBase = url.pathname.replace(/\/+$/, '').replace(/\/v1$/, '');
  url.pathname = gatewayBase + path;
  const controller = new AbortController();
  const cancel = () => {
    if (!response.writableFinished) controller.abort();
  };
  response.once('close', cancel);
  if (response.destroyed) cancel();

  try {
    const upstream = await requestGateway(url, config.gatewayToken, body, controller.signal);
    if (upstream.statusCode >= 300 && upstream.statusCode < 400) {
      upstream.destroy();
      throw new ProxyError(502, 'The OpenClaw Gateway redirected the request.', 'upstream_redirect');
    }
    const mediaType = upstream.headers['content-type']?.split(';', 1)[0].trim().toLowerCase();
    const isJson = mediaType === 'application/json' || mediaType?.endsWith('+json');
    const isEventStream = upstream.statusCode === 200 && mediaType === 'text/event-stream';
    if (!isJson && !isEventStream) {
      upstream.destroy();
      for (const name of ['retry-after', 'x-request-id']) {
        if (upstream.headers[name]) response.setHeader(name, upstream.headers[name]);
      }
      const status = upstream.statusCode >= 400 ? upstream.statusCode : 502;
      throw new ProxyError(status, 'The Gateway returned an unexpected response format. Check the API endpoint.', 'invalid_upstream_response');
    }
    const headers = Object.fromEntries(responseHeaders
      .filter((name) => upstream.headers[name] !== undefined)
      .map((name) => [name, upstream.headers[name]]));
    response.writeHead(upstream.statusCode, { ...headers, 'Cache-Control': 'no-store', 'X-Accel-Buffering': 'no' });
    response.flushHeaders();
    await pipeline(upstream, response);
  } finally {
    response.off('close', cancel);
  }
}

function createProxy(config) {
  const authorization = Buffer.from(config.proxyKey);
  const model = { id: config.clientModel, object: 'model', created: 0, owned_by: 'openclaw' };

  return http.createServer({ headersTimeout: 10_000, requestTimeout: 60_000 }, async (request, response) => {
    try {
      const bearer = /^Bearer +([^\s]+)$/i.exec(request.headers.authorization ?? '');
      const supplied = Buffer.from(bearer?.[1] ?? '');
      if (supplied.length !== authorization.length || !timingSafeEqual(supplied, authorization)) {
        response.setHeader('WWW-Authenticate', 'Bearer');
        throw new ProxyError(401, 'A valid proxy API key is required.', 'invalid_api_key');
      }

      const path = request.url.split('?', 1)[0].replace(/\/+$/, '');
      if (request.method === 'GET' && path === '/v1/models') {
        sendJson(response, 200, { object: 'list', data: [model] });
        return;
      }
      if (request.method === 'GET' && path.startsWith('/v1/models/')) {
        let modelId;
        try {
          modelId = decodeURIComponent(path.slice('/v1/models/'.length));
        } catch {
          throw new ProxyError(400, 'The model ID is incorrectly encoded.');
        }
        if (modelId !== model.id) throw new ProxyError(404, 'This model is unavailable.', 'model_not_found');
        sendJson(response, 200, model);
        return;
      }
      if (request.method !== 'POST' || !generationPaths.has(path)) {
        throw new ProxyError(404, 'This API route is unavailable.');
      }

      const payload = await readPayload(request);
      if (payload.model !== undefined && payload.model !== model.id) {
        throw new ProxyError(404, 'Choose the model ID advertised by this proxy.', 'model_not_found');
      }
      await relay(response, path, payload, config);
    } catch (error) {
      if (response.destroyed) return;
      if (response.headersSent) {
        response.destroy();
        return;
      }
      if (!request.complete) response.setHeader('Connection', 'close');
      const failure = error instanceof ProxyError
        ? error
        : new ProxyError(502, 'The OpenClaw Gateway is unavailable.', 'upstream_unavailable');
      sendJson(response, failure.status, {
        error: {
          message: failure.message,
          type: failure.status >= 500 ? 'api_error' : 'invalid_request_error',
          code: failure.code,
        },
      });
    }
  });
}

try {
  const config = loadConfig(process.env);
  const server = createProxy(config);
  server.on('error', (error) => {
    console.error(`Cannot start the proxy (${error.code ?? 'server error'}).`);
    process.exitCode = 1;
  });
  server.listen(config.port, '127.0.0.1', () => {
    console.log(`Proxy Base URL: http://127.0.0.1:${config.port}/v1`);
    console.log(`Client model: ${config.clientModel}; OpenClaw target: ${config.agentModel}`);
  });
} catch (error) {
  console.error(error instanceof TypeError ? 'OPENCLAW_GATEWAY_URL is not a valid URL.' : error.message);
  process.exitCode = 1;
}
