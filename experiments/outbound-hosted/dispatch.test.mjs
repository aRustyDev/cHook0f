import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { createHmac } from 'node:crypto';
import { test } from 'node:test';
import { pathToFileURL } from 'node:url';
import { dispatch } from './dispatch.mjs';
import { dispatchOutcome } from './observability.mjs';

const signingMaterial = Buffer.alloc(32, 17).toString('base64');
const receiverUrl = 'https://controlled-receiver.example.invalid/one-event';
const signerUrl = 'https://candidate-signer.example.invalid/v1/secret/data/aethersprite/qualification';
const attempt = {
  application_id: 'scope-one', receiver: receiverUrl, key_ref: new URL(signerUrl).pathname, key_version: 2,
  event_id: '01000000-0000-4000-8000-000000000001', event_type_name: 'status.page.published',
  payload: Buffer.from([0, 255, 127, 10, 13]), payload_content_type: 'application/octet-stream+base64',
};
const clock = () => Date.parse('2026-12-11T15:00:00Z');

function keyResponse({version = 2, key = signingMaterial, cache = 'no-store'} = {}) {
  return Response.json({data: {metadata: {version}, data: {key}}}, {headers: {'cache-control': cache}});
}

function fixture({signer = keyResponse, receiver = () => new Response('ack'), fresh = true} = {}) {
  const timeline = [];
  const requests = {};
  const input = {
    store: {
      async start() { timeline.push('start'); return fresh; },
      async settle(lease, outcome) {
        assert.equal(lease, attempt);
        timeline.push(outcome);
        return true;
      },
    },
    signerService: {async fetch(url, init) {
      timeline.push('key');
      requests.signer = {url, init};
      return signer();
    }},
    receiverService: {async fetch(url, init) {
      timeline.push('send');
      requests.receiver = {url, init};
      return receiver();
    }},
    attempt, scope: attempt.application_id, clock, receiverUrl, signerUrl, signerToken: 'synthetic-workload-token',
  };
  return {input, requests, timeline};
}

test('signs original bytes with the exact version and bounds the response', async () => {
  let cancelled = false;
  const {input, requests, timeline} = fixture({receiver: () => new Response(new ReadableStream({
    pull(controller) { controller.enqueue(new Uint8Array(40)); },
    cancel() { cancelled = true; },
  }))});
  assert.deepEqual(await dispatch(input), {
    outcome: 'succeeded', version: 2, status: 200, settled: true, captured: 32, truncated: true,
  });
  assert.deepEqual(timeline, ['key', 'start', 'send', 'succeeded']);
  assert.equal(requests.signer.url, signerUrl + '?version=2');
  assert.equal(requests.signer.init.cache, 'no-store');
  assert.equal(requests.signer.init.redirect, 'manual');
  assert.equal(requests.receiver.url, receiverUrl);
  assert.equal(requests.receiver.init.redirect, 'manual');
  assert.equal(requests.receiver.init.body, attempt.payload);
  assert.equal(cancelled, true);
  const h = requests.receiver.init.headers;
  const names = 'content-type x-event-id x-event-type';
  const timestamp = clock() / 1_000;
  const signedPrefix = [timestamp, names, h['content-type'], h['x-event-id'], h['x-event-type'], ''].join('.');
  const mac = createHmac('sha256', signingMaterial).update(signedPrefix).update(attempt.payload).digest('hex');
  assert.equal(h['x-hook0-signature'], `t=${timestamp},h=${names},v1=${mac}`);
});

test('HTTP 400 settles as failed and retains the failed telemetry outcome', async () => {
  const {input, timeline} = fixture({receiver: () => new Response(null, {status: 400})});
  const result = await dispatch(input);
  assert.equal(result.outcome, 'failed');
  assert.equal(result.settled, true);
  assert.equal(dispatchOutcome(result.outcome), 'failed');
  assert.deepEqual(timeline, ['key', 'start', 'send', 'failed']);
});

test('denied, unavailable, malformed and wrong-version signer results are held before send', async () => {
  for (const signer of [
    ...[403, 404, 503, 307].map((status) => () => new Response(null, {status})),
    () => { throw new Error('signer unavailable'); },
    () => keyResponse({version: 3}),
    () => keyResponse({key: 'wrong'}),
    () => keyResponse({cache: 'public'}),
    () => new Response('x'.repeat(2_049), {headers: {'cache-control': 'no-store'}}),
  ]) {
    const {input, timeline} = fixture({signer});
    assert.deepEqual(await dispatch(input), {outcome: 'held'});
    assert.deepEqual(timeline, ['key']);
  }
});

test('foreign scope, changed route, wrong leaf and missing bindings hold without I/O', async () => {
  for (const changed of [
    {application_id: 'scope-two'},
    {receiver: receiverUrl + '/other'},
    {key_ref: '/v1/secret/data/aethersprite/other'},
    {key_version: undefined},
  ]) {
    const {input, timeline} = fixture();
    assert.deepEqual(await dispatch({...input, attempt: {...attempt, ...changed}}), {outcome: 'held'});
    assert.deepEqual(timeline, []);
  }
  const {input, timeline} = fixture();
  assert.deepEqual(await dispatch({...input, receiverService: undefined}), {outcome: 'held'});
  assert.deepEqual(timeline, []);
  await assert.rejects(() => dispatch({...input, receiverUrl: 'http://controlled-receiver.example.invalid/'}),
    /canonical HTTPS/);
});

test('a stale lease cannot send, and receiver ambiguity has no settlement', async () => {
  const stale = fixture({fresh: false});
  assert.deepEqual(await dispatch(stale.input), {outcome: 'stale'});
  assert.deepEqual(stale.timeline, ['key', 'start']);
  const lost = fixture({receiver: () => { throw new Error('lost response'); }});
  assert.deepEqual(await dispatch(lost.input), {outcome: 'ambiguous', version: 2});
  assert.deepEqual(lost.timeline, ['key', 'start', 'send']);
  const redirect = fixture({receiver: () => Response.redirect('https://other.invalid/', 307)});
  assert.equal((await dispatch(redirect.input)).outcome, 'failed');
  assert.deepEqual(redirect.timeline, ['key', 'start', 'send', 'failed']);
});

const {HOOK0_TS, HOOK0_RUST} = process.env;
test('both pinned native verifiers accept canonical secret text for exact JSON and binary',
  {skip: !HOOK0_TS || !HOOK0_RUST ? 'use the pinned verification build' : false}, async () => {
    const {default: sdk} = await import(pathToFileURL(HOOK0_TS));
    const text = Buffer.from(' { "glyph" : "☃" }\n');
    for (const [payload, contentType] of [
      [text, 'application/json'],
      [attempt.payload, attempt.payload_content_type],
    ]) {
      const {input, requests} = fixture();
      const entry = {...attempt, payload, payload_content_type: contentType};
      input.store.settle = async () => true;
      await dispatch({...input, attempt: entry});
      const {'x-hook0-signature': signature, ...headers} = requests.receiver.init.headers;
      assert(sdk.verifyWebhookSignatureWithCurrentTime(
        signature, payload, new Headers(headers), signingMaterial, 300, new Date(clock())));
      const verified = spawnSync(HOOK0_RUST, {
        encoding: 'utf8',
        input: JSON.stringify({action: 'verify', signature, headers: Object.entries(headers),
          payload: [...payload], secret: signingMaterial, now: new Date(clock())}),
      });
      assert.equal(verified.status, 0);
      assert.equal(verified.stdout.trim(), 'true');
    }
  });
