// Disposable local integration witness. No network destination is used.
import assert from 'node:assert/strict';
import {DatabaseSync} from 'node:sqlite';
import {readFileSync} from 'node:fs';
import {pathToFileURL} from 'node:url';
import {resolve} from 'node:path';
import {randomUUID} from 'node:crypto';
import pg from 'pg';
import {mlflowStore} from './mlflow-store.mjs';
import {mlflowHeaders} from './mlflow-profile.mjs';

if (!process.env.TENJIN_REPO || !process.env.LOCAL_POSTGRES_URL) throw Error('local Tenjin repository and PostgreSQL URL required');
if (process.env.TENJIN_R2_LIVE !== '0') throw Error('live R2 must be disabled');
const target = new URL(process.env.LOCAL_POSTGRES_URL);
if (target.protocol !== 'postgresql:' || target.hostname !== '127.0.0.1' || target.pathname !== '/fixture') throw Error('disposable loopback database required');
const root = resolve(process.env.TENJIN_REPO);
const {admit} = await import(pathToFileURL(root + '/workers/core/hook-state.mjs'));
const sqlite = new DatabaseSync(':memory:');
const d1 = {prepare(sql) { return {bind(...args) { return {
  async run() { return sqlite.prepare(sql).run(...args); },
  async first() { return sqlite.prepare(sql).get(...args) ?? null; },
}; }}; }};
const client = new pg.Client({connectionString:process.env.LOCAL_POSTGRES_URL});
const schema = 'fixture_' + randomUUID().replaceAll('-','');
let created = false;
try {
  for (const file of ['workers/core/schema.sql','workers/core/tracking.sql','workers/core/artifacts.sql',
    'workers/core/registry.sql','workers/core/migrations/0004_local_transactions.sql',
    'workers/core/migrations/0007_hook_receipts.sql']) sqlite.exec(readFileSync(root+'/'+file,'utf8'));
  sqlite.exec("INSERT INTO webhook_subscriptions VALUES ('a',1,'registered_model.created',1),('b',1,'registered_model.created',1)");
  sqlite.exec("INSERT INTO registered_models(name,created_at,actor_id) VALUES ('model',1,'fixture')");
  const event = sqlite.prepare('SELECT * FROM hook_event_snapshots').get();
  await client.connect();
  await client.query(`CREATE SCHEMA ${schema}`);
  created = true;
  await client.query(`SET search_path TO ${schema}`);
  await client.query(readFileSync(new URL('./mlflow-store.sql',import.meta.url),'utf8'));
  await client.query("INSERT INTO mlflow_policy VALUES ('scope','a',1,true),('scope','b',1,true)");
  const store = mlflowStore(client);
  const body = Buffer.from(JSON.stringify({entity:'registered_model',action:'created',timestamp:event.occurred_at,
    data:{name:JSON.parse(event.payload).name,tags:{},description:''}}));
  const timestamp = Math.floor(Date.parse(event.occurred_at)/1000);
  for (const subscriber of ['a','b']) {
    const receipt = await admit(d1,event.event_id,subscriber,1);
    const entry = {id:receipt.delivery_id,subscriber,revision:1,body,timestamp,signingKeyRef:subscriber==='a'?'fixture-key':null};
    assert.ok(await store.admit('scope',entry));
    assert.ok(await store.admit('scope',entry));
    assert.equal(await store.admit('foreign',entry),null);
    await assert.rejects(() => store.admit('scope',{...entry,body:Buffer.from('{}')}),/conflict/);
    const claim = await store.claim('scope',entry.id,100,110);
    assert.equal(claim.epoch,1);
    assert.equal(await store.claim('scope',entry.id,101,111),null);
    const second = await store.claim('scope',entry.id,110,120);
    assert.equal(await store.settle('scope',entry.id,claim.epoch,111,'success'),false);
    const headers = mlflowHeaders({deliveryId:entry.id,timestamp, payload:body, key:subscriber==='a'?'fixture-secret':null});
    assert.equal(Boolean(headers['x-mlflow-signature']),subscriber==='a');
    assert.equal(await store.settle('scope',entry.id,second.epoch,111,'success'),true);
    await store.markDispatched('scope',entry.id);
    assert.equal(await store.settle('scope',entry.id,second.epoch,112,'failed'),false);
  }
  const {rows:[result]} = await client.query("SELECT count(*)::int n FROM mlflow_delivery WHERE outcome='success' AND dispatch");
  assert.equal(result.n,2);
  await client.query("UPDATE mlflow_policy SET enabled=false WHERE scope='scope' AND subscriber='b'");
  const denied = {id:'disabled',subscriber:'b',revision:1,body,timestamp};
  assert.equal(await store.admit('scope',denied),null);
  console.log('PASS committed Tenjin events admitted once to scoped PostgreSQL receipts, signed/unsigned headers and fenced terminal settlement');
} finally {
  sqlite.close();
  try { if (created) await client.query(`DROP SCHEMA ${schema} CASCADE`); }
  finally { await client.end().catch(()=>{}); }
}
