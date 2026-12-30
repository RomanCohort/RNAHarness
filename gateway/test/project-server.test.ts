import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createServer, type Server } from 'node:http';
import { test, type TestContext } from 'node:test';

import { createProjectServer } from '../src/project-server.ts';

async function listen(t: TestContext, server: Server): Promise<string> {
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => {
    server.close();
    server.closeAllConnections();
  });
  const address = server.address();
  assert.ok(address && typeof address === 'object');
  return 'http://127.0.0.1:' + address.port;
}

test('project mode only accepts an explicit loopback core', () => {
  for (const invalid of [
    '', 'http://localhost:8765', 'https://127.0.0.1:8765', 'http://127.0.0.1:0',
    'http://127.0.0.1:65536', 'http://127.0.0.1:80/path', 'http://127.0.0.1:80?query',
  ]) {
    assert.throws(() => createProjectServer(invalid), /RNAHARNESS_CORE_URL/);
  }
});

test('rejects chat, unrecognized routes, query parameters and oversized bodies locally', async t => {
  let forwarded = 0;
  const core = await listen(t, createServer((_, res) => {
    forwarded++;
    res.end();
  }));
  const base = await listen(t, createProjectServer(core));
  const tasks = base + '/v1/projects/A/tasks';
  assert.equal((await fetch(base + '/health')).status, 200);
  assert.equal((await fetch(base + '/messages', { method: 'POST' })).status, 404);
  assert.equal((await fetch(tasks + '?token=example')).status, 404);
  assert.equal((await fetch(tasks, { method: 'DELETE' })).status, 404);
  assert.equal((await fetch(tasks, { method: 'POST', body: 'x'.repeat(16385) })).status, 413);
  const cancel = base + '/v1/tasks/' + 'a'.repeat(32) + '/cancel';
  assert.equal((await fetch(cancel, { method: 'POST', body: '{}' })).status, 400);
  assert.equal(forwarded, 0);
});

test('forwards only client contract headers and strips upstream cookies', async t => {
  const core = await listen(t, createServer((req, res) => {
    res.writeHead(202, { 'set-cookie': 'secret=internal', 'content-type': 'application/json' });
    res.end(JSON.stringify(req.headers));
  }));
  const base = await listen(t, createProjectServer(core));
  const response = await fetch(base + '/v1/projects/A/tasks', {
    method: 'POST',
    headers: {
      authorization: 'Bearer fake',
      'content-type': 'application/json',
      'idempotency-key': 'one',
      'x-actor-id': 'other',
      cookie: 'unrelated=true',
    },
    body: '{}',
  });
  assert.equal(response.status, 202);
  assert.match(response.headers.get('cache-control') ?? '', /no-store/);
  assert.equal(response.headers.get('set-cookie'), null);
  const headers = await response.json() as Record<string, string>;
  assert.equal(headers.authorization, 'Bearer fake');
  assert.equal(headers['idempotency-key'], 'one');
  assert.equal(headers['content-length'], '2');
  assert.equal(headers['content-type'], 'application/json');
  assert.equal(headers['x-actor-id'], undefined);
  assert.equal(headers.cookie, undefined);
});

test('passes SSE through immediately and disconnects the core when the reader leaves', { timeout: 5000 }, async t => {
  const closed = Promise.withResolvers<void>();
  const core = await listen(t, createServer((req, res) => {
    res.on('close', () => closed.resolve());
    res.writeHead(200, { 'content-type': 'text/event-stream' });
    res.write(': cursor ' + req.headers['last-event-id'] + '\n\n');
  }));
  const base = await listen(t, createProjectServer(core));
  const response = await fetch(base + '/v1/projects/A/events', { headers: { 'last-event-id': 'demo' } });
  assert.equal(response.headers.get('x-accel-buffering'), 'no');
  const reader = response.body!.getReader();
  assert.equal(new TextDecoder().decode((await reader.read()).value), ': cursor demo\n\n');
  await reader.cancel();
  await closed.promise;
});

test('reports an unavailable core without following a fallback route', async t => {
  const server = createServer();
  const core = await listen(t, server);
  const base = await listen(t, createProjectServer(core));
  await new Promise<void>(resolve => server.close(() => resolve()));
  const response = await fetch(base + '/v1/projects/A/tasks');
  assert.equal(response.status, 503);
  assert.deepEqual(await response.json(), { error: 'core_unavailable' });
});

test('limits handover traffic to review, scoped evidence and separate decisions', async t => {
  const seen: string[] = [];
  const core = await listen(t, createServer((req, res) => {
    seen.push(req.method + ' ' + req.url);
    res.end();
  }));
  const base = await listen(t, createProjectServer(core));
  const project = '/v1/projects/A/transfers';
  const transfer = '/v1/transfers/' + 'a'.repeat(32);
  const evidence = transfer + '/artifacts/' + 'b'.repeat(32);
  const allowed = [
    'POST ' + project, 'GET ' + transfer, 'GET ' + evidence, 'GET ' + evidence + '/lineage',
    ...['approve', 'receipt', 'revoke'].map(action => 'POST ' + transfer + '/' + action),
  ];
  for (const route of allowed) {
    const [method, path] = route.split(' ');
    assert.equal((await fetch(base + path, { method })).status, 200);
  }
  for (const path of [project + '/prepare', transfer + '/extend', transfer + '/history',
    '/v1/actors/alice/disable', evidence, transfer + '/approve?reviewer=bob']) {
    assert.equal((await fetch(base + path, { method: 'POST' })).status, 404);
  }
  assert.equal((await fetch(base + project)).status, 404);
  assert.equal((await fetch(base + transfer + '/approve')).status, 404);
  assert.deepEqual(seen, allowed);
});

test('restricts project knowledge to typed routes without query strings or operator actions', async t => {
  const seen: string[] = [];
  const core = await listen(t, createServer((req, res) => {
    seen.push(req.method + ' ' + req.url);
    res.end();
  }));
  const base = await listen(t, createProjectServer(core));
  const path = '/v1/projects/A/knowledge/';
  const id = 'c'.repeat(32);
  const doc = path + 'documents/' + id;
  const allowed = [
    'POST ' + path + 'search', 'POST ' + path + 'summaries', 'POST ' + doc + '/export',
    ...['documents', 'summaries', 'sessions', 'citations'].map(kind => 'GET ' + path + kind + '/' + id),
  ];
  for (const route of allowed) {
    const [method, resource] = route.split(' ');
    const reply = await fetch(base + resource, { method });
    assert.equal(reply.status, 200);
    assert.match(reply.headers.get('cache-control') ?? '', /no-store/);
  }
  for (const operation of ['index', 'publish', 'grants', 'exports', 'search?query=private', 'documents/' + id + '/access']) {
    assert.equal((await fetch(base + path + operation, { method: 'POST' })).status, 404);
  }
  assert.equal((await fetch(base + doc + '/export')).status, 404);
  assert.equal((await fetch(base + path + 'search')).status, 404);
  assert.equal((await fetch(base + doc + '?actor_id=alice')).status, 404);
  assert.deepEqual(seen, allowed);
});
