/** Opt-in project API. The local core owns authentication, scheduling and event history. */
import { Agent, createServer, request, type IncomingMessage, type ServerResponse } from 'node:http';

const routes = [
  /^GET \/v1\/projects\/[A-Za-z0-9_-]{1,64}\/(tasks|events)$/,
  /^POST \/v1\/projects\/[A-Za-z0-9_-]{1,64}\/(tasks|transfers)$/,
  /^POST \/v1\/projects\/[A-Za-z0-9_-]{1,64}\/knowledge\/(search|summaries)$/,
  /^GET \/v1\/projects\/[A-Za-z0-9_-]{1,64}\/knowledge\/(documents|summaries|citations|sessions)\/[a-f0-9]{32}$/,
  /^POST \/v1\/projects\/[A-Za-z0-9_-]{1,64}\/knowledge\/documents\/[a-f0-9]{32}\/export$/,
  /^GET \/v1\/transfers\/[a-f0-9]{32}$/,
  /^POST \/v1\/transfers\/[a-f0-9]{32}\/(approve|revoke|receipt)$/,
  /^GET \/v1\/transfers\/[a-f0-9]{32}\/artifacts\/[a-f0-9]{32}(\/lineage)?$/,
  /^GET \/v1\/tasks\/[a-f0-9]{32}$/,
  /^POST \/v1\/tasks\/[a-f0-9]{32}\/cancel$/,
  /^GET \/v1\/artifacts\/[a-f0-9]{32}(\/lineage)?$/,
];
const maxBytes = 16 * 1024;

function error(res: ServerResponse, status: number, code: string): void {
  if (res.headersSent) {
    res.destroy();
    return;
  }
  res.writeHead(status, { 'content-type': 'application/json', 'cache-control': 'no-store' });
  res.end(JSON.stringify({ error: code }));
}

function forward(req: IncomingMessage, res: ServerResponse, port: number, agent: Agent, body: Buffer): void {
  const headers: Record<string, string> = { 'content-length': String(body.length) };
  for (const name of ['authorization', 'idempotency-key', 'last-event-id', 'content-type']) {
    const value = req.headers[name];
    if (typeof value === 'string') headers[name] = value;
  }
  const upstream = request({
    hostname: '127.0.0.1', port, agent, path: req.url, method: req.method, headers,
  }, (reply) => {
    res.writeHead(reply.statusCode ?? 502, {
      'content-type': reply.headers['content-type'] ?? 'application/json',
      'cache-control': 'no-store, no-transform',
      'x-accel-buffering': 'no',
      ...(reply.statusCode === 401 ? { 'www-authenticate': 'Bearer' } : {}),
    });
    reply.on('error', () => res.destroy());
    reply.pipe(res);
  });
  // The core emits a keepalive every 15 seconds even on quiet event streams.
  upstream.setTimeout(35_000, () => upstream.destroy(new Error('core timeout')));
  upstream.on('error', () => {
    if (!res.destroyed) error(res, 503, 'core_unavailable');
  });
  res.on('close', () => {
    if (!res.writableFinished) upstream.destroy();
  });
  upstream.end(body);
}

export function createProjectServer(origin: string) {
  const match = /^http:\/\/127\.0\.0\.1:([0-9]{1,5})\/?$/.exec(origin);
  const port = Number(match?.[1]);
  if (!match || port < 1 || port > 65535) {
    throw new Error('RNAHARNESS_CORE_URL must be http://127.0.0.1:<port>');
  }
  // Node's global agent can inherit HTTP_PROXY. Never send local credentials through it.
  const agent = new Agent({ keepAlive: true });
  const server = createServer((req, res) => {
    if (req.method === 'GET' && req.url === '/health') {
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ ok: true, mode: 'project' }));
      return;
    }
    if (!routes.some(route => route.test(`${req.method} ${req.url}`))) {
      error(res, 404, 'not_found');
      return;
    }
    if (port === req.socket.localPort) {
      // Fail closed if the operator points the gateway back at itself.
      error(res, 503, 'core_unavailable');
      return;
    }
    const chunks: Buffer[] = [];
    let size = 0;
    req.on('error', () => res.destroy());
    req.on('data', (chunk: Buffer) => {
      size += chunk.length;
      if (size <= maxBytes) chunks.push(chunk);
      else if (!res.headersSent) error(res, 413, 'body_too_large');
    });
    req.on('end', () => {
      if (res.destroyed || res.headersSent) return;
      if (size && (req.method !== 'POST' || req.url?.endsWith('/cancel'))) {
        error(res, 400, 'unexpected_body');
        return;
      }
      forward(req, res, port, agent, Buffer.concat(chunks));
    });
  });
  server.on('close', () => agent.destroy());
  return server;
}
