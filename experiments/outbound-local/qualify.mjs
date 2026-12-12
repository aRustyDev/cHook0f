import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import http from 'node:http';
import https from 'node:https';
import { pathToFileURL } from 'node:url';
import pg from 'pg';
import { origin } from './origin.mjs';
import { dispatch, effect, responseCap } from './transport.mjs';

const {Pool} = pg;
const fixture = ['PGPORT', 'PGPASSWORD', 'FIXTURE_KEY', 'FIXTURE_CERT', 'HOOK0_TS', 'HOOK0_RUST'];
for (const key of fixture) assert(process.env[key], `missing fixture input ${key}`);
const sdk = (await import(pathToFileURL(process.env.HOOK0_TS))).default;
const tls = {key: await readFile(process.env.FIXTURE_KEY), cert: await readFile(process.env.FIXTURE_CERT)};
const db = {user: 'fixture', host: '127.0.0.1', port: Number(process.env.PGPORT),
  password: process.env.PGPASSWORD, connectionTimeoutMillis: 3_000};
const originPool = new Pool({...db, database: 'origin'});
const receiverPool = new Pool({...db, database: 'receiver'});
const appA = '01000000-0000-4000-8000-000000000001';
const appB = '01000000-0000-4000-8000-000000000002';
const type = 'status.page.published';
const jsonBytes = Buffer.from('{\n  "state" : "ok", "glyph" : "☃"\n}\n');
const binaryBytes = Buffer.from([0, 10, 255, 46, 128, 13]);
const tokenA = randomBytes(24).toString('hex');
const tokenB = randomBytes(24).toString('hex');
const signingSecret = randomBytes(32).toString('hex');
const tokens = new Map([[tokenA, appA], [tokenB, appB]]);
const keyRef = 'fixture/deja/one-destination';
const clockStart = Date.parse('2026-01-01T00:00:00Z');
let now = clockStart;
const clock = () => now;
const store = origin(originPool, clock);
const faults = new Map();
const requests = [];
const received = new Map();
const receiverFailures = new Map();
const handlerErrors = [];
const handlers = [];
let lookup = 'ready';
let redirectTargetHits = 0;
const eventId = (index) => `02000000-0000-4000-8000-${String(index).padStart(12, '0')}`;

function wire(id, app = appA, tier = 'none', bytes = jsonBytes, binary = false) {
  return {event_id: id, application_id: app, event_type: type,
    payload: bytes.toString(binary ? 'base64' : 'utf8'),
    payload_content_type: binary ? 'application/octet-stream+base64' : 'application/json',
    occurred_at: new Date(clockStart).toISOString(), labels: {tier}};
}

function native(input) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.env.HOOK0_RUST, {stdio: ['pipe', 'pipe', 'pipe'],
      env: {PATH: process.env.PATH, NO_PROXY: '127.0.0.1'}});
    let answer = '';
    child.stdout.setEncoding('utf8').on('data', (chunk) => { answer += chunk; });
    child.stderr.resume();
    child.stdin.on('error', reject);
    child.once('error', reject);
    child.once('close', (code) => {
      const readback = answer.trim();
      if (code !== 0 || !['true', 'false'].includes(readback)) reject(new Error('native probe failed'));
      else resolve(readback === 'true');
    });
    child.stdin.end(JSON.stringify(input));
  });
}

async function readBody(request) {
  let length = 0;
  const parts = [];
  for await (const chunk of request) {
    length += chunk.length;
    if (length > 32_768) throw new Error('fixture request exceeded bound');
    parts.push(chunk);
  }
  return Buffer.concat(parts);
}

async function listen(server, handle) {
  handlers.push(server);
  server.on('request', (request, response) => {
    handle(request, response).catch((error) => {
      handlerErrors.push(error);
      response.destroy();
    });
  });
  await new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', resolve);
  });
  return server.address().port;
}

function sendJson(response, result) {
  const [status, value] = result;
  response.writeHead(status, {'content-type': status >= 400 ? 'application/problem+json' : 'application/json'});
  response.end(value === null ? undefined : JSON.stringify(value));
}

function verifyTs(signature, payload, headers, secret = signingSecret, timestamp = clock()) {
  try {
    return sdk.verifyWebhookSignatureWithCurrentTime(signature, payload, new Headers(headers), secret, 300, new Date(timestamp));
  } catch {
    return false;
  }
}

async function verifyRust(signature, payload, headers, secret = signingSecret, timestamp = clock()) {
  return native({action: 'verify', signature, payload: [...payload],
    headers: Object.entries(headers), secret, now: new Date(timestamp)});
}

try {
  await originPool.query(await readFile(new URL('./origin.sql', import.meta.url), 'utf8'));
  await receiverPool.query(`CREATE TABLE effect (
    route text, event_id uuid, sha text NOT NULL, receipt uuid NOT NULL, PRIMARY KEY (route, event_id))`);
  const receiverPort = await listen(https.createServer(tls), async (request, response) => {
    if (request.url === '/forbidden-redirect-target') {
      redirectTargetHits++;
      return response.writeHead(500).end();
    }
    assert.equal(request.method, 'POST');
    const body = await readBody(request);
    const id = request.headers['x-event-id'];
    const signature = request.headers['x-hook0-signature'];
    const headers = Object.fromEntries(['content-type', 'x-event-id', 'x-event-type']
      .map((name) => [name, request.headers[name]]));
    if (!verifyTs(signature, body, headers) || !await verifyRust(signature, body, headers)) {
      return response.writeHead(401).end();
    }
    const prior = received.get(id) ?? [];
    prior.push({bytes: body, headers, signature});
    received.set(id, prior);
    if (request.url === '/redirect') {
      return response.writeHead(307, {location: '/forbidden-redirect-target'}).end();
    }
    const failure = receiverFailures.get(id);
    receiverFailures.delete(id);
    if (failure === 'retry') return response.writeHead(503).end();
    const receipt = await effect(receiverPool, request.url, id, body);
    if (!receipt) return response.writeHead(409).end();
    if (failure === 'drop') return response.destroy();
    response.writeHead(200).end(JSON.stringify({receipt, padding: 'x'.repeat(200)}));
  });
  const receiverBase = `https://127.0.0.1:${receiverPort}`;
  const allowed = new Set(['alpha', 'beta', 'redirect'].map((path) => `${receiverBase}/${path}`));
  for (const tier of ['alpha', 'beta']) {
    await originPool.query(`INSERT INTO subscription(id, application_id, event_type, required_labels, receiver, key_ref, key_version)
      VALUES ($1,$2,$3,$4,$5,$6,1)`, [tier, appA, type, {tier}, `${receiverBase}/${tier}`, keyRef]);
  }
  await originPool.query(`INSERT INTO subscription(id, application_id, event_type, required_labels, receiver, key_ref, key_version)
    VALUES ($1,$2,$3,$4,$5,$6,1)`, ['foreign-alpha', appB, type, {tier: 'foreign'}, `${receiverBase}/alpha`, keyRef]);

  const producerPort = await listen(http.createServer(), async (request, response) => {
    const body = await readBody(request);
    const url = new URL(request.url, 'http://127.0.0.1');
    const bearer = /^Bearer ([0-9a-f]+)$/.exec(request.headers.authorization ?? '');
    const scope = bearer && tokens.get(bearer[1]);
    let id;
    try { id = JSON.parse(body)?.event_id; } catch { /* origin validates input */ }
    const faultKey = `${scope}:${id}`;
    const fault = faults.get(faultKey);
    faults.delete(faultKey);
    const result = await store.request({method: request.method, url, token: scope, body,
      before: fault, after: fault});
    if (id) requests.push({id, scope, path: url.pathname, status: result?.[0] ?? 'dropped'});
    if (result === null) return response.destroy();
    sendJson(response, result);
  });
  const base = `http://127.0.0.1:${producerPort}`;
  const call = (path, data, token = tokenA) => fetch(base + path, {
    method: data === undefined ? 'GET' : 'POST',
    redirect: 'manual',
    headers: {authorization: `Bearer ${token}`, 'content-type': 'application/json'},
    body: data === undefined ? undefined : JSON.stringify(data),
  });
  const post = (value, token, slash = false) => call(`/api/v1/event${slash ? '/' : ''}`, value, token);
  const attemptRows = (id) => originPool.query('SELECT * FROM attempt WHERE event_id = $1 ORDER BY id', [id]).then(({rows}) => rows);
  const effectRows = (id) => receiverPool.query('SELECT * FROM effect WHERE event_id = $1', [id]).then(({rows}) => rows);
  const eventRow = (id) => originPool.query('SELECT * FROM event WHERE event_id = $1', [id]).then(({rows}) => rows[0]);
  const outboxRows = (id) => originPool.query(`SELECT outbox.* FROM outbox JOIN attempt
    ON attempt.id = outbox.attempt_id WHERE attempt.event_id = $1 ORDER BY attempt_id`, [id]).then(({rows}) => rows);
  const fault = (app, id, kind) => faults.set(`${app}:${id}`, kind);
  const result = (gate, observed) => console.log(JSON.stringify({gate, status: 'passed', observed}));
  const execute = (attempt) => dispatch({store, attempt, clock, allowed, certificate: tls.cert,
    resolveKey: async (scope, ref, version) => {
      if (lookup === 'unavailable' || scope !== appA || ref !== keyRef || version !== 1) return null;
      if (lookup === 'wrong-version') return {version: 2, secret: 'synthetic-mismatch'};
      return {version: 1, secret: signingSecret};
    }});
  const client = (app, token) => new sdk.Hook0Client(base + '/api/v1/', app, token);
  const tsSend = (app, token, input) => client(app, token).sendEvent(new sdk.Event(
    type, input.payload, input.payload_content_type, input.labels, undefined, new Date(input.occurred_at), input.event_id));
  const rustSend = (app, token, input) => native({action: 'send', base: base + '/api/v1/',
    application: app, token, id: input.event_id, timestamp: input.occurred_at,
    payload: input.payload, content_type: input.payload_content_type, tier: input.labels.tier});
  const statuses = (input, scope) => requests.filter((entry) => entry.id === input && entry.scope === scope)
    .map(({status}) => status);

  const denied = wire(eventId(1), appB, 'alpha');
  assert.equal((await post(denied, 'unknown')).status, 401);
  assert.equal((await post(denied, tokenA)).status, 403);
  assert.equal(await eventRow(denied.event_id), undefined);
  const rolled = wire(eventId(2), appA, 'alpha');
  fault(appA, rolled.event_id, 'rollback');
  assert.equal((await post(rolled)).status, 503);
  assert.equal(await eventRow(rolled.event_id), undefined);
  assert.deepEqual(await attemptRows(rolled.event_id), []);
  assert.deepEqual(await outboxRows(rolled.event_id), []);
  result('admission-scope-and-rollback', {unauthorized: 401, foreignScope: 403, rolledBack: ['event', 'attempt', 'outbox']});

  const direct = wire(eventId(3));
  const first = await post(direct);
  assert.equal(first.status, 201);
  const receipt = await first.json();
  assert.equal(receipt.event_id, direct.event_id);
  assert.equal(receipt.application_id, appA);
  assert.equal(receipt.received_at, new Date((await eventRow(direct.event_id)).received_at).toISOString());
  const duplicate = await post(direct, tokenA, true);
  assert.equal(duplicate.status, 409);
  assert.deepEqual(await duplicate.json(), {id: 'EventAlreadyIngested'});
  const changed = await post({...direct, payload: '{"state":"ok"}'}, tokenA, true);
  assert.equal(changed.status, 409);
  assert.deepEqual(await changed.json(), {id: 'EventBodyConflict'});
  const foreign = await post({...direct, application_id: appB}, tokenB, true);
  assert.equal(foreign.status, 409);
  assert.deepEqual(await foreign.json(), {id: 'EventIdUnavailable'});
  assert.equal((await post(wire(eventId(4)), tokenA, true)).status, 201);
  const racingId = eventId(5);
  const racing = await Promise.all([post(wire(racingId)), post(wire(racingId, appB), tokenB, true)]);
  assert.deepEqual(racing.map(({status}) => status).sort(), [201, 409]);
  assert.equal((await racing.find(({status}) => status === 409).json()).id, 'EventIdUnavailable');
  assert.deepEqual(await attemptRows(direct.event_id), []);
  assert.deepEqual(await outboxRows(direct.event_id), []);
  result('aliases-and-zero-match', {aliases: 2, committedZeroMatchReceipt: true, ownershipWinners: 1, changedBody: 409});

  const tsEvent = wire(eventId(10), appA, 'alpha');
  const rustEvent = wire(eventId(11), appA, 'beta', binaryBytes, true);
  for (const {send, input} of [{send: tsSend, input: tsEvent}, {send: rustSend, input: rustEvent}]) {
    fault(appA, input.event_id, 'drop');
    assert(await send(appA, tokenA, input));
    assert.deepEqual(statuses(input.event_id, appA), ['dropped', 409]);
    if (send === tsSend) await assert.rejects(send(appA, tokenA, input));
    else assert.equal(await send(appA, tokenA, input), false);
    fault(appB, input.event_id, 'temporary');
    const foreignInput = {...input, application_id: appB};
    if (send === tsSend) await assert.rejects(send(appB, tokenB, foreignInput));
    else assert.equal(await send(appB, tokenB, foreignInput), false);
    assert.deepEqual(statuses(input.event_id, appB), [503, 409]);
    assert.equal((await eventRow(input.event_id)).application_id, appA);
    assert.equal((await attemptRows(input.event_id)).length, 1);
  }
  for (const input of [tsEvent, rustEvent]) {
    const expectedPath = '/api/v1/event';
    assert(requests.filter((request) => request.id === input.event_id).every(({path}) => path === expectedPath));
  }
  const generated = new sdk.generated.EventsApi({
    async request({method, path, query, body}) {
      const url = new URL(path, base);
      url.search = new URLSearchParams(query);
      const response = await fetch(url, {method, body, redirect: 'manual',
        headers: {authorization: `Bearer ${tokenA}`, 'content-type': 'application/json'}});
      return {status: response.status, payload: await response.text()};
    },
  });
  const generatedId = eventId(12);
  assert.equal((await generated.ingest(wire(generatedId))).event_id, generatedId);
  assert.equal(requests.find(({id}) => id === generatedId).path, '/api/v1/event/');
  result('unmodified-sdk-retries', {sdkVersions: ['typescript 3.0.0', 'rust 3.0.0'],
    sameOwner: ['dropped', 409], foreign: [503, 409], generatedAlias: '/api/v1/event/'});

  const [alpha] = await attemptRows(tsEvent.event_id);
  const [beta] = await attemptRows(rustEvent.event_id);
  assert.equal(alpha.subscription_id, 'alpha');
  assert.equal(beta.subscription_id, 'beta');
  await store.markPublished(alpha.id);
  assert.notEqual((await outboxRows(tsEvent.event_id))[0].published_at, null);
  assert((await store.repair()).includes(alpha.id));
  const firstClaims = await Promise.all([store.claim(alpha.id), store.claim(alpha.id)]);
  assert.equal(firstClaims.filter(Boolean).length, 1);
  const firstClaim = firstClaims.find(Boolean);
  receiverFailures.set(tsEvent.event_id, 'drop');
  assert.equal((await execute(firstClaim)).outcome, 'ambiguous');
  const [earlierEffect] = await effectRows(tsEvent.event_id);
  assert(earlierEffect?.receipt);
  assert.equal((await attemptRows(tsEvent.event_id))[0].state, 'leased');
  assert(!(await store.repair()).includes(alpha.id));
  now += 1_001;
  assert((await store.repair()).includes(alpha.id));
  const recovery = await store.claim(alpha.id);
  assert.equal(recovery.epoch, firstClaim.epoch + 1);
  assert.equal(await store.settle(firstClaim, 'retry'), false);
  const terminal = await execute(recovery);
  assert.deepEqual(terminal, {status: 200, captured: responseCap, truncated: true,
    outcome: 'succeeded', settled: true, version: 1});
  assert.equal((await effectRows(tsEvent.event_id))[0].receipt, earlierEffect.receipt);
  assert.equal((await effectRows(tsEvent.event_id)).length, 1);
  assert.equal(received.get(tsEvent.event_id).length, 2);
  assert(received.get(tsEvent.event_id).every(({bytes}) => bytes.equals(jsonBytes)));
  assert.equal(await store.claim(alpha.id), undefined);
  assert.equal((await attemptRows(tsEvent.event_id)).length, 1);
  result('idle-repair-and-lost-ack', {publishedHintDropped: true, winningClaims: 1, sent: 2,
    receiverEffects: 1, staleSettlement: false, cappedResponseBytes: responseCap});

  lookup = 'unavailable';
  const held = await store.claim(beta.id);
  assert.deepEqual(await execute(held), {outcome: 'held'});
  lookup = 'wrong-version';
  assert.deepEqual(await execute(held), {outcome: 'held'});
  assert.equal((await attemptRows(rustEvent.event_id))[0].started_epoch, 0);
  assert.deepEqual(await effectRows(rustEvent.event_id), []);
  now += 1_001;
  assert((await store.repair()).includes(beta.id));
  lookup = 'ready';
  assert.equal((await execute(await store.claim(beta.id))).outcome, 'succeeded');
  assert.equal((await attemptRows(rustEvent.event_id))[0].started_key_version, 1);
  const [binaryReceived] = received.get(rustEvent.event_id);
  assert.equal(binaryReceived.headers['content-type'], 'application/octet-stream+base64');
  assert.deepEqual(binaryReceived.bytes, binaryBytes);
  assert.deepEqual((await eventRow(rustEvent.event_id)).payload, binaryBytes);
  const changedBytes = Buffer.from(binaryBytes);
  changedBytes[0] = 1;
  const {signature, headers} = binaryReceived;
  for (const check of [verifyTs, verifyRust]) {
    assert(await check(signature, binaryBytes, headers));
    assert.equal(await check(signature, changedBytes, headers), false);
    assert.equal(await check(signature, binaryBytes, {...headers, 'x-event-type': 'wrong'}), false);
    assert.equal(await check(signature, binaryBytes, headers, 'wrong'), false);
    assert.equal(await check(signature, binaryBytes, headers, signingSecret, clock() + 301_000), false);
  }
  result('native-v1-and-held-key', {verified: ['typescript', 'rust'], bothOriginalBodies: true,
    negativesPerVerifier: 4, heldBeforeSendStart: ['unavailable', 'wrong-version'], resumedVersion: 1});

  const retryId = eventId(13);
  assert.equal((await post(wire(retryId, appA, 'beta'))).status, 201);
  const [retryFirst] = await attemptRows(retryId);
  const sending = await store.claim(retryFirst.id);
  receiverFailures.set(retryId, 'retry');
  assert.equal((await execute(sending)).outcome, 'retry');
  assert.equal(await store.settle(sending, 'retry'), false);
  const [previous, successor] = await attemptRows(retryId);
  assert.equal(previous.state, 'retried');
  assert.equal(successor.previous, previous.id);
  assert.deepEqual((await outboxRows(retryId)).map(({attempt_id}) => attempt_id), [previous.id, successor.id]);
  assert.equal(await store.claim(successor.id), undefined);
  now += 3_000;
  assert((await store.repair()).includes(successor.id));
  assert.equal((await execute(await store.claim(successor.id))).outcome, 'succeeded');
  assert.equal((await effectRows(retryId)).length, 1);
  result('retry-successor', {successors: 1, intents: 1, earlyClaim: false, rediscoveredAtDue: true});

  await originPool.query('UPDATE subscription SET receiver = $1 WHERE id = $2', [receiverBase + '/redirect', 'beta']);
  const redirectId = eventId(14);
  assert.equal((await post(wire(redirectId, appA, 'beta'))).status, 201);
  const [redirected] = await attemptRows(redirectId);
  assert.equal((await execute(await store.claim(redirected.id))).status, 307);
  assert.equal(redirectTargetHits, 0);
  assert.deepEqual(await effectRows(redirectId), []);
  await originPool.query('UPDATE subscription SET enabled = false WHERE id = $1', ['alpha']);
  const replayPath = `/api/v1/events/${tsEvent.event_id}/replay`;
  assert.equal((await call(replayPath, {application_id: appB}, tokenB)).status, 404);
  assert.equal((await call(replayPath, {application_id: appA})).status, 204);
  assert.equal((await eventRow(tsEvent.event_id)).latest_run, 1);
  assert.equal((await attemptRows(tsEvent.event_id)).length, 1);
  const detail = await call(`/api/v1/events/${tsEvent.event_id}?application_id=${appA}`);
  assert.equal(detail.status, 200);
  assert.deepEqual(Buffer.from((await detail.json()).payload, 'base64'), jsonBytes);
  result('redirect-detail-and-replay', {redirectFollowed: false, foreignReplay: 404, scopedReplay: 204,
    zeroMatchReplayRetainsHistory: true, originalDetailBytes: true});

  const history = [];
  for (let n = 1; n <= 101; n++) {
    now++;
    const ownId = eventId(100 + n);
    assert.equal((await post(wire(ownId))).status, 201);
    history.unshift(ownId);
  }
  now++;
  assert.equal((await post(wire(eventId(300), appB), tokenB)).status, 201);
  const list = await call(`/api/v1/events/?application_id=${appA}`);
  assert.equal(list.status, 200);
  const summaries = await list.json();
  assert.deepEqual(summaries.map(({event_id}) => event_id), history.slice(0, 100));
  assert(summaries.every((entry) => !Object.hasOwn(entry, 'payload')));
  assert.deepEqual(await attemptRows(history[0]), []);
  assert.deepEqual(await store.repair(), []);
  assert.equal((await originPool.query("SELECT id FROM attempt WHERE state IN ('pending','leased')")).rowCount, 0);
  assert.deepEqual(handlerErrors, []);
  result('scoped-history-and-drain', {summaries: 100, includesRecentZeroMatch: true, foreignSummary: false,
    storesDrained: true});
} finally {
  tokens.clear();
  for (const server of handlers) {
    await new Promise((resolve) => {
      server.close(resolve);
      server.closeAllConnections();
    });
  }
  await Promise.all([originPool.end(), receiverPool.end()]);
}
