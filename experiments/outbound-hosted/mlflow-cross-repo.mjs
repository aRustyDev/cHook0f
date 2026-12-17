// Disposable local integration witness. No network destination is used.
import assert from 'node:assert/strict';
import {DatabaseSync} from 'node:sqlite';
import {readFileSync} from 'node:fs';
import {pathToFileURL} from 'node:url';
import {resolve} from 'node:path';
import {randomUUID,createHmac} from 'node:crypto';
import {createServer} from 'node:http';
import pg from 'pg';
import {mlflowStore} from './mlflow-store.mjs';
import {mlflowHeaders} from './mlflow-profile.mjs';
import {sendLocal} from './mlflow-local-sender.mjs';

if (!process.env.TENJIN_REPO || !process.env.LOCAL_POSTGRES_URL) throw Error('local Tenjin repository and PostgreSQL URL required');
if (process.env.TENJIN_R2_LIVE !== '0') throw Error('live R2 must be disabled');
const target = new URL(process.env.LOCAL_POSTGRES_URL);
if (target.protocol !== 'postgresql:' || target.hostname !== '127.0.0.1' || target.pathname !== '/fixture' || target.search || target.hash) throw Error('disposable loopback database without URL options required');
const root = resolve(process.env.TENJIN_REPO);
const {admit,bindTransport,projectSettlement} = await import(pathToFileURL(root + '/workers/core/hook-state.mjs'));
const sqlite = new DatabaseSync(':memory:');
const d1 = {prepare(sql) { return {bind(...args) { return {
  async run() { return sqlite.prepare(sql).run(...args); },
  async first() { return sqlite.prepare(sql).get(...args) ?? null; },
}; }}; }};
const client = new pg.Client({connectionString:process.env.LOCAL_POSTGRES_URL});
const control = new pg.Client({connectionString:process.env.LOCAL_POSTGRES_URL});
const received = [];
const receiverHandler = (request,response) => {
  const chunks = [];
  request.on('data', chunk => chunks.push(chunk));
  request.on('end', () => {
    const body = Buffer.concat(chunks);
    received.push({headers:request.headers,body});
    const attempts = received.filter(x=>x.headers['x-mlflow-delivery-id']===request.headers['x-mlflow-delivery-id']).length;
    if (request.url === '/lost' && attempts === 1) request.socket.destroy();
    else if (request.url === '/retry' && attempts === 1) { response.writeHead(429); response.end(); }
    else { response.writeHead(204); response.end(); }
  });
};
const server = createServer(receiverHandler);
const server2 = createServer(receiverHandler);
const schema = 'fixture_' + randomUUID().replaceAll('-','');
let created = false;
try {
  await new Promise((resolve,reject)=>server.listen(0,'127.0.0.1',resolve).once('error',reject));
  await new Promise((resolve,reject)=>server2.listen(0,'127.0.0.1',resolve).once('error',reject));
  const receiver = `http://127.0.0.1:${server.address().port}/receiver`;
  const receiver2 = `http://127.0.0.1:${server2.address().port}/receiver`;
  for (const file of ['workers/core/schema.sql','workers/core/tracking.sql','workers/core/artifacts.sql',
    'workers/core/registry.sql','workers/core/migrations/0004_local_transactions.sql',
    'workers/core/migrations/0007_hook_receipts.sql','workers/core/migrations/0011_hook_transport_projection.sql']) sqlite.exec(readFileSync(root+'/'+file,'utf8'));
  sqlite.exec("INSERT INTO webhook_subscriptions VALUES ('a',1,'registered_model.created',1),('b',1,'registered_model.created',1)");
  sqlite.exec("INSERT INTO registered_models(name,created_at,actor_id) VALUES ('model',1,'fixture')");
  const event = sqlite.prepare('SELECT * FROM hook_event_snapshots').get();
  await client.connect();
  await client.query(`CREATE SCHEMA ${schema}`);
  created = true;
  await client.query(`SET search_path TO ${schema}`);
  await control.connect();
  await control.query(`SET search_path TO ${schema}`);
  await client.query(readFileSync(new URL('./mlflow-store.sql',import.meta.url),'utf8'));
  await client.query("INSERT INTO mlflow_policy(scope,subscriber,revision,enabled) VALUES ('scope','a',1,true),('scope','b',1,true)");
  const store = mlflowStore(client);
  const body = Buffer.from(JSON.stringify({entity:'registered_model',action:'created',timestamp:event.occurred_at,
    data:{name:JSON.parse(event.payload).name,tags:{},description:''}}));
  const timestamp = Math.floor(Date.parse(event.occurred_at)/1000);
  for (const subscriber of ['a','b']) {
    const destination = subscriber === 'a' ? receiver : receiver2;
    const receipt = await admit(d1,event.event_id,subscriber,1);
    const entry = {id:receipt.delivery_id,subscriber,revision:1,body,timestamp,signingKeyRef:subscriber==='a'?'fixture-key':null};
    assert.ok(await store.admit('scope',entry));
    assert.equal(await bindTransport(d1,'scope',entry.id,event.event_id,subscriber,1),true);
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
    if (subscriber === 'a') assert.deepEqual(await sendLocal({store,scope:'scope',attempt:second,receiver:destination,allowedReceiver:destination,keys:new Map(),now:()=>111}),{outcome:'held'});
    const output = await sendLocal({store,scope:'scope',attempt:second,receiver:destination,allowedReceiver:destination,keys:new Map([['fixture-key','fixture-secret']]),now:()=>111});
    assert.deepEqual(output,{outcome:'success',status:204,settled:true});
    const seen = received.at(-1);
    assert.equal(seen.headers['x-mlflow-delivery-id'],entry.id);
    assert.deepEqual(seen.body,body);
    assert.equal(seen.headers['x-mlflow-timestamp'],'111');
    if (subscriber === 'a') assert.equal(seen.headers['x-mlflow-signature'],'v1,'+createHmac('sha256','fixture-secret').update(`${entry.id}.111.`).update(body).digest('base64'));
    else assert.equal(seen.headers['x-mlflow-signature'],undefined);
    const authoritative = (await client.query("SELECT d.epoch,d.outcome,r.outcome AS receipt FROM mlflow_delivery d JOIN mlflow_attempt_receipt r ON r.delivery_id=d.id AND r.epoch=d.epoch WHERE d.scope=$1 AND d.id=$2",['scope',entry.id])).rows[0];
    assert.equal(authoritative.receipt,'success');
    assert.equal(await projectSettlement(d1,'foreign',entry.id,event.event_id,subscriber,1,0,authoritative.epoch,authoritative.outcome),false);
    assert.equal(await projectSettlement(d1,'scope',entry.id,event.event_id,subscriber,1,0,authoritative.epoch,authoritative.outcome),true);
    assert.equal(await projectSettlement(d1,'scope',entry.id,event.event_id,subscriber,1,0,authoritative.epoch+1,'exhausted'),false);
    await store.markDispatched('scope',entry.id);
    assert.equal(await store.settle('scope',entry.id,second.epoch,112,'failed'),false);
  }
  const {rows:[result]} = await client.query("SELECT count(*)::int n FROM mlflow_delivery WHERE outcome='success' AND dispatch");
  assert.equal(result.n,2);
  assert.equal(sqlite.prepare("SELECT count(*) n FROM hook_receipts WHERE outcome='success' AND transport_scope='scope'").get().n,2);
  await client.query("UPDATE mlflow_policy SET enabled=false WHERE scope='scope' AND subscriber='b'");
  const denied = {id:'disabled',subscriber:'b',revision:1,body,timestamp};
  assert.equal(await store.admit('scope',denied),null);
  await client.query("INSERT INTO mlflow_policy(scope,subscriber,revision,enabled) VALUES ('scope','c',1,true)");
  const next = {id:'controlled-race',subscriber:'c',revision:1,body,timestamp,signingKeyRef:'fixture-key'};
  await store.admit('scope',next);
  const race = await store.claim('scope',next.id,100,110);
  await control.query('BEGIN');
  await control.query("UPDATE mlflow_policy SET enabled=false WHERE scope='scope' AND subscriber='c'");
  const count = received.length;
  const racingSend = sendLocal({store,scope:'scope',attempt:race,receiver,allowedReceiver:receiver,keys:new Map([['fixture-key','fixture-secret']]),now:()=>101});
  await new Promise(resolve=>setImmediate(resolve));
  await control.query('COMMIT');
  assert.deepEqual(await racingSend,{outcome:'held'});
  assert.equal(received.length,count);
  await client.query("UPDATE mlflow_policy SET enabled=true WHERE scope='scope' AND subscriber='c'");
  const lost = await store.claim('scope',next.id,110,120);
  const lostReceiver = receiver.replace('/receiver','/lost');
  assert.deepEqual(await sendLocal({store,scope:'scope',attempt:lost,receiver:lostReceiver,allowedReceiver:lostReceiver,keys:new Map([['fixture-key','fixture-secret']]),now:()=>111}),{outcome:'ambiguous'});
  const replay = await store.claim('scope',next.id,120,130);
  assert.deepEqual(await sendLocal({store,scope:'scope',attempt:replay,receiver:lostReceiver,allowedReceiver:lostReceiver,keys:new Map([['fixture-key','fixture-secret']]),now:()=>121}),{outcome:'success',status:204,settled:true});
  const sends = received.filter(x=>x.headers['x-mlflow-delivery-id']===next.id);
  assert.equal(sends.length,2);
  assert.deepEqual(sends.map(s=>s.headers['x-mlflow-timestamp']),['111','121']);
  for (const [i, sent] of sends.entries()) {
    assert.deepEqual(sent.body,body);
    assert.equal(sent.headers['x-mlflow-signature'],'v1,'+createHmac('sha256','fixture-secret').update(`${next.id}.${i===0?111:121}.`).update(body).digest('base64'));
  }
  const throttled = {id:'throttled',subscriber:'c',revision:1,body,timestamp};
  await store.admit('scope',throttled);
  const retryReceiver = receiver.replace('/receiver','/retry');
  const firstRetry = await store.claim('scope',throttled.id,140,150);
  assert.deepEqual(await sendLocal({store,scope:'scope',attempt:firstRetry,receiver:retryReceiver,allowedReceiver:retryReceiver,keys:new Map(),now:()=>141}),{outcome:'pending',status:429,settled:true});
  assert.equal(await store.claim('scope',throttled.id,142,150),null);
  const secondRetry = await store.claim('scope',throttled.id,143,150);
  assert.deepEqual(await sendLocal({store,scope:'scope',attempt:secondRetry,receiver:retryReceiver,allowedReceiver:retryReceiver,keys:new Map(),now:()=>144}),{outcome:'success',status:204,settled:true});
  await assert.rejects(()=>sendLocal({store,scope:'scope',attempt:replay,receiver:'https://example.com/',allowedReceiver:'https://example.com/',keys:new Map(),now:()=>121}),/loopback/);
  console.log('PASS committed Tenjin events admitted once to scoped PostgreSQL receipts, signed/unsigned headers and fenced terminal settlement');
} finally {
  sqlite.close();
  try { await control.query('ROLLBACK').catch(()=>{}); if (created) await client.query(`DROP SCHEMA ${schema} CASCADE`); }
  finally { await control.end().catch(()=>{}); await client.end().catch(()=>{}); await Promise.all([server,server2].map(s=>new Promise(resolve=>s.close(resolve)))); }
}
