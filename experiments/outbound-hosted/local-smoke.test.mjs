import assert from 'node:assert/strict';
import { createHash, randomBytes } from 'node:crypto';
import { once } from 'node:events';
import { readFile } from 'node:fs/promises';
import { test } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { convertV4MiniflareOptions, Miniflare } from 'miniflare';
import pg from 'pg';
import { compatibilityDate, compatibilityFlags } from './config.mjs';
import { receiverServer } from './receiver.mjs';

const scopeA = '01000000-0000-4000-8000-000000000001';
const scopeB = '01000000-0000-4000-8000-000000000002';
const eventId = (n) => '02000000-0000-4000-8000-' + String(n).padStart(12, '0');
const receiver = 'https://receiver.example.invalid/aethersprite';
const signer = 'https://signer.example.invalid/v1/secret/data/aethersprite/trial';
const route = new URL(receiver).pathname;
const leaf = new URL(signer).pathname;
const type = 'status.page.published';
const cron = '* * * * *';
const key = randomBytes(32).toString('base64');
const tokenA = randomBytes(32).toString('base64url');
const tokenB = randomBytes(32).toString('base64url');
const signerToken = randomBytes(32).toString('base64url');
const config = Object.fromEntries(['PORT', 'PASSWORD', 'KEY', 'CERT'].map((name) =>
  [name, process.env['AETHERSPRITE_FIXTURE_' + name]]));
const role = (name) => 'aethersprite_trial_' + name;
const sql = (path) => readFile(new URL(path, import.meta.url), 'utf8');
const url = (user, password, db) => `postgresql://${user}:${password}@127.0.0.1:${config.PORT}/${db}`;
const wire = (n, scope = scopeA, tier = 'alpha', bytes) => ({
  event_id: eventId(n), application_id: scope, event_type: type, occurred_at: '2026-01-01T00:00:00Z',
  payload: bytes ? bytes.toString('base64') : '{\n "glyph": "☃" }\n',
  payload_content_type: bytes ? 'application/octet-stream+base64' : 'application/json', labels: {tier},
});

async function waitFor(read) {
  for (let retry = 0; retry < 50; retry++) {
    const value = await read();
    if (value) return value;
    await delay(120);
  }
  assert.fail('timed out waiting for local committed evidence');
}

test('deployable Worker bundles against scoped PostgreSQL and a controlled HTTPS receiver', {timeout: 50_000}, async (t) => {
  assert(Object.values(config).every(Boolean), 'start the isolated fixture with bash run-smoke.sh');
  const db = (name, user = 'fixture', password = config.PASSWORD) =>
    new pg.Pool({connectionString: url(user, password, name), connectionTimeoutMillis: 2_000});
  const pools = [];
  const track = (pool) => { pools.push(pool); return pool; };
  const origin = track(db('origin'));
  const effects = track(db('receiver'));
  t.after(async () => { await Promise.all(pools.map((pool) => pool.end())); });
  const passwords = Object.fromEntries(['admit', 'dispatch', 'receiver', 'verify'].map((name) =>
    [name, randomBytes(18).toString('hex')]));
  for (const [name, password] of Object.entries(passwords)) {
    await origin.query(`CREATE ROLE ${role(name)} LOGIN PASSWORD '${password}'`);
  }
  await origin.query(await sql('../outbound-local/origin.sql'));
  await origin.query(await sql('./origin-grants.sql'));
  await effects.query(await sql('./receiver.sql'));
  await effects.query(await sql('./receiver-grants.sql'));
  for (const tier of ['alpha', 'beta']) {
    await origin.query(`INSERT INTO subscription(id,application_id,event_type,required_labels,receiver,key_ref,key_version)
      VALUES ($1,$2,$3,$4,$5,$6,1)`, [tier, scopeA, type, {tier}, receiver, leaf]);
  }
  // Installed only in the disposable origin by the fixture owner.
  await origin.query(`CREATE FUNCTION reject_fixture_attempt() RETURNS trigger LANGUAGE plpgsql AS
    $$ BEGIN IF NEW.event_id = '${eventId(9)}' THEN RAISE EXCEPTION 'fixture interruption'; END IF; RETURN NEW; END; $$;
    CREATE TRIGGER reject_fixture_attempt AFTER INSERT ON attempt FOR EACH ROW EXECUTE FUNCTION reject_fixture_attempt();`);
  const verifiedOrigin = track(db('origin', role('verify'), passwords.verify));
  const verifiedEffects = track(db('receiver', role('verify'), passwords.verify));
  const apiRole = track(db('origin', role('admit'), passwords.admit));
  const dispatchRole = track(db('origin', role('dispatch'), passwords.dispatch));
  const receiverRole = track(db('receiver', role('receiver'), passwords.receiver));
  const [cert, tlsKey] = await Promise.all([readFile(config.CERT), readFile(config.KEY)]);
  const dropped = new Set([eventId(4)]);
  const received = new Map();
  const server = receiverServer({cert, key: tlsKey, pool: receiverRole, route, keys: [{version: 1, secret: key}],
    async afterEffect(request, response) {
      const id = request.headers.get('x-event-id');
      const {receipt} = await response.json();
      received.set(id, [...(received.get(id) ?? []), receipt]);
      return dropped.delete(id);
    },
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise((resolve) => server.close(resolve)));

  const signerDeny = {value: false};
  const worker = (name, accessRole) => ({
    name, modules: true, scriptPath: fileURLToPath(new URL('dist/' + name + '.js', import.meta.url)),
    compatibilityDate, compatibilityFlags,
    hyperdrives: {ORIGIN: url(role(accessRole), passwords[accessRole], 'origin')},
  });
  const local = new Miniflare(convertV4MiniflareOptions({workers: [
    {...worker('producer', 'admit'), bindings: {SCOPE_A: scopeA, SCOPE_B: scopeB,
      PRODUCER_TOKEN_A: tokenA, PRODUCER_TOKEN_B: tokenB}},
    {...worker('background', 'dispatch'), bindings: {SIGNING_SCOPE: scopeA, SIGNER_URL: signer,
      SIGNER_TOKEN: signerToken, RECEIVER_URL: receiver},
    queueProducers: {HINTS: 'trial-hints'},
    queueConsumers: {'trial-hints': {maxBatchSize: 1, maxBatchTimeout: 1, maxRetries: 1}},
    serviceBindings: {
      SIGNER(request) {
        assert.equal(request.url, signer + '?version=1');
        assert.equal(request.headers.get('x-vault-token'), signerToken);
        return signerDeny.value ? new Response(null, {status: 404}) :
          Response.json({data: {metadata: {version: 1}, data: {key}}}, {headers: {'cache-control': 'no-store'}});
      },
      RECEIVER: {external: {address: '127.0.0.1:' + server.address().port, https: {
        certificateHost: new URL(receiver).hostname,
        tlsOptions: {trustBrowserCas: false, trustedCertificates: [cert.toString()]},
      }}},
    }},
  ]}));
  t.after(() => local.dispose());
  const producer = await local.getWorker('producer');
  const background = await local.getWorker('background');
  const hints = await local.getQueueProducer('HINTS', 'background');
  const schedule = async () => {
    const result = await background.scheduled({cron});
    assert.equal(result.outcome, 'ok');
  };
  const post = (event, token = tokenA, slash = false) => producer.fetch('https://trial.example.invalid/api/v1/event' + (slash ? '/' : ''),
    {method: 'POST', body: JSON.stringify(event), headers: {authorization: 'Bearer ' + token, 'content-type': 'application/json'}});
  const attempts = (n) => verifiedOrigin.query(`SELECT attempt.*, outbox.published_at FROM attempt JOIN outbox ON outbox.attempt_id = attempt.id
    WHERE event_id = $1 ORDER BY id`, [eventId(n)]).then(({rows}) => rows);
  const effect = (n) => verifiedEffects.query('SELECT * FROM effect WHERE event_id = $1', [eventId(n)]).then(({rows}) => rows);

  await t.test('separate login grants and bounded scoped admission with atomic rollback', async () => {
    await assert.rejects(apiRole.query("UPDATE attempt SET state = 'failed'"), {code: '42501'});
    await assert.rejects(dispatchRole.query("DELETE FROM event"), {code: '42501'});
    await assert.rejects(verifiedOrigin.query('SELECT payload FROM event'), {code: '42501'});
    await assert.rejects(verifiedEffects.query('DELETE FROM effect'), {code: '42501'});
    assert.equal((await post(wire(1), tokenB)).status, 403);
    assert.equal((await post(wire(9))).status, 503);
    assert.equal((await verifiedOrigin.query('SELECT event_id FROM event WHERE event_id=$1', [eventId(9)])).rowCount, 0);
    assert.deepEqual(await attempts(9), []);
    const admitted = await Promise.all([post(wire(1)), post(wire(1, scopeB), tokenB, true)]);
    assert.deepEqual(admitted.map((entry) => entry.status).sort(), [201, 409]);
    const denied = admitted.find((entry) => entry.status === 409);
    assert.equal((await denied.json()).id, 'EventIdUnavailable');
    assert.equal((await post(wire(2), tokenA, true)).status, 201);
    const change = await post({...wire(2), payload: '{"changed":true}'});
    assert.equal(change.status, 409);
    assert.equal((await change.json()).id, 'EventBodyConflict');
    assert.equal((await post(wire(2))).status, 409);
    assert.equal((await post(wire(3, scopeB, 'none'), tokenB, true)).status, 201);
    assert.deepEqual(await attempts(3), []);
    assert.equal((await attempts(2)).length, 1);
    // Never let the foreign scope in the concurrency race generate delivery work.
    if ((await attempts(1)).length) await origin.query("UPDATE attempt SET state='failed' WHERE event_id=$1", [eventId(1)]);
  });

  await t.test('actual Queue handler delivers byte-exact signed JSON and ignores duplicate hints', async () => {
    await schedule();
    await waitFor(async () => (await attempts(2))[0].state === 'succeeded');
    assert.equal((await effect(2)).length, 1);
    assert.equal((await effect(2))[0].sha, createHash('sha256').update(wire(2).payload).digest('hex'));
    assert.equal((await effect(2))[0].key_version, 1);
    const row = (await attempts(2))[0];
    assert(row.published_at !== null);
    await hints.send({attemptId: row.id});
    await schedule();
    assert.equal((await attempts(2))[0].epoch, 1);
    assert.equal(received.get(eventId(2)).length, 1);
  });

  await t.test('independent Cron repairs a lost hint and a lost acknowledgment with one binary effect', async () => {
    const binary = Buffer.from([0, 10, 255, 46, 128, 13]);
    assert.equal((await post(wire(4, scopeA, 'beta', binary))).status, 201);
    const [{id}] = await attempts(4);
    await origin.query('UPDATE outbox SET published_at = $1 WHERE attempt_id = $2', [Date.now() - 60_000, id]);
    await schedule();
    const [first] = await attempts(4);
    assert.equal(first.state, 'leased');
    assert.equal(first.started_epoch, 1);
    const [committed] = await effect(4);
    assert.equal(committed.sha, createHash('sha256').update(binary).digest('hex'));
    await origin.query('UPDATE attempt SET lease_until = $1 WHERE id = $2', [Date.now() - 1, id]);
    await schedule();
    const [repaired] = await attempts(4);
    assert.equal(repaired.state, 'succeeded');
    assert.equal(repaired.epoch, 2);
    assert.equal((await effect(4)).length, 1);
    assert.deepEqual(received.get(eventId(4)), [committed.receipt, committed.receipt]);
  });

  await t.test('an unavailable pinned version leaves the original obligation pending recovery', async () => {
    signerDeny.value = true;
    assert.equal((await post(wire(5))).status, 201);
    const [{id}] = await attempts(5);
    await origin.query('UPDATE outbox SET published_at = $1 WHERE attempt_id = $2', [Date.now() - 60_000, id]);
    await schedule();
    const [held] = await attempts(5);
    assert.equal(held.state, 'leased');
    assert.equal(held.started_epoch, 0);
    assert.equal((await effect(5)).length, 0);
    signerDeny.value = false;
    await origin.query('UPDATE attempt SET lease_until = $1 WHERE id = $2', [Date.now() - 1, id]);
    await schedule();
    assert.equal((await attempts(5))[0].state, 'succeeded');
    assert.equal((await effect(5)).length, 1);
  });
});
