import assert from 'node:assert/strict';
import {DatabaseSync} from 'node:sqlite';
import {pathToFileURL} from 'node:url';
import {resolve} from 'node:path';
import {randomUUID} from 'node:crypto';
import {readFileSync} from 'node:fs';
import {setTimeout as delay} from 'node:timers/promises';
import {Miniflare,convertV4MiniflareOptions} from 'miniflare';
import pg from 'pg';
import {compatibilityDate,compatibilityFlags} from './config.mjs';

if (!process.env.TENJIN_REPO) throw Error('Tenjin checkout required');
if (process.env.TENJIN_R2_LIVE !== '0' || !process.env.LOCAL_POSTGRES_URL || !process.env.MLFLOW_BUILD_DIR) throw Error('local fixture settings required');
const target = new URL(process.env.LOCAL_POSTGRES_URL);
if (target.protocol !== 'postgresql:' || target.hostname !== '127.0.0.1' || target.pathname !== '/fixture' || target.search || target.hash) throw Error('loopback database without URL options required');
// Hyperdrive reconstructs its connection string and drops PostgreSQL URL
// options, so a per-connection search_path does not reach the Worker.
// Give this run its own disposable database instead.
const database = 'fixture_' + randomUUID().replaceAll('-','');
const admin = new pg.Client({connectionString:target.href});
target.pathname = '/' + database;
const client = new pg.Client({connectionString:target.href});
let created=false, mf;
const root=resolve(process.env.TENJIN_REPO);
const {admit,bindTransport,projectSettlement,markDispatched}=await import(pathToFileURL(root+'/workers/core/hook-state.mjs'));
const {syncTransportReceipt,replayTransport}=await import(pathToFileURL(root+'/workers/core/hook-transport-sync.mjs'));
const sqlite=new DatabaseSync(':memory:');
const d1={prepare(sql){return {bind(...args){return {async run(){return sqlite.prepare(sql).run(...args)},async first(){return sqlite.prepare(sql).get(...args)??null}}}}}};
for(const file of ['schema.sql','tracking.sql','artifacts.sql','registry.sql','migrations/0004_local_transactions.sql','migrations/0007_hook_receipts.sql','migrations/0011_hook_transport_projection.sql','migrations/0013_hook_replay_authorizations.sql']) sqlite.exec(readFileSync(root+'/workers/core/'+file,'utf8'));
sqlite.exec("INSERT INTO webhook_subscriptions VALUES ('a',1,'registered_model.created',1),('b',1,'registered_model.created',1); INSERT INTO registered_models(name,created_at,actor_id) VALUES ('fixture',1,'fixture')");
const snapshot=sqlite.prepare('SELECT event_id,event_type,payload,occurred_at FROM hook_event_snapshots').get();
const event=snapshot.event_id;
const timestamp=Math.floor(Date.parse(snapshot.occurred_at)/1000);
assert.ok(Number.isSafeInteger(timestamp) && timestamp>1);
assert.equal(snapshot.event_type,'registered_model.created');
const body=Buffer.from(JSON.stringify({entity:'registered_model',action:'created',timestamp:snapshot.occurred_at,
  data:{name:JSON.parse(snapshot.payload).name,tags:{},description:''}}));
assert.equal(JSON.parse(body).data.name,'fixture');
const scope='01000000-0000-4000-8000-000000000001', scopeB='01000000-0000-4000-8000-000000000002';
const entries=[];
for(const sub of ['a','b']) {const row=await admit(d1,event,sub,1); assert.equal(await bindTransport(d1,scope,row.delivery_id,event,sub,1),true); entries.push({sub,id:row.delivery_id});}
try {
  await admin.connect(); await admin.query(`CREATE DATABASE ${database}`); created=true;
  await client.connect();
  await client.query(readFileSync(new URL('./mlflow-store.sql',import.meta.url),'utf8'));
  const token='a'.repeat(43), tokenB='b'.repeat(43), receiver='https://mlflow-receiver.example.invalid/fixture', receiverB='https://mlflow-receiver.example.invalid/fixture-b';
  for(const {sub} of entries) await client.query('INSERT INTO mlflow_policy(scope,subscriber,revision,enabled,receiver,signing_key_ref) VALUES ($1,$2,1,true,$3,NULL)',[scope,sub,sub==='b'?receiverB:receiver]);
  const received=[], acknowledgements=[];
  const worker = name => ({name,modules:true,script:readFileSync(process.env.MLFLOW_BUILD_DIR+'/'+name+'.js','utf8'),compatibilityDate,compatibilityFlags,
    hyperdrives:{ORIGIN:target.href}});
  mf = new Miniflare(convertV4MiniflareOptions({workers:[
    {...worker('producer'),bindings:{SCOPE_A:scope,SCOPE_B:scopeB,PRODUCER_TOKEN_A:token,PRODUCER_TOKEN_B:tokenB,MLFLOW_REPLAY_TOKEN:'c'.repeat(43),MLFLOW_ACTIVATION_TOKEN:'d'.repeat(43),MLFLOW_LOCAL_FIXTURE:'1',MLFLOW_SCOPE:scope}},
    {...worker('background'),bindings:{MLFLOW_LOCAL_FIXTURE:'1',MLFLOW_SCOPE:scope,MLFLOW_RECEIVER_URL:receiver,MLFLOW_RECEIVER_URL_B:receiverB,MLFLOW_SECONDARY_SUBSCRIBER:'b'},
      queueProducers:{HINTS:'fixture-hints'},queueConsumers:{'fixture-hints':{maxBatchSize:1,maxBatchTimeout:1,maxRetries:1}},
      serviceBindings:{async RECEIVER(request){received.push({binding:'a',body:Buffer.from(await request.arrayBuffer()),id:request.headers.get('x-mlflow-delivery-id')});return new Response(null,{status:204});},
        async RECEIVER_B(request){received.push({binding:'b',body:Buffer.from(await request.arrayBuffer()),id:request.headers.get('x-mlflow-delivery-id')});return new Response(null,{status:204});},
        async MLFLOW_ACK_RECEIPT(request){acknowledgements.push(await request.json());return new Response(null,{status:204});}}},
  ]}));
  const producer=await mf.getWorker('producer');
  const queue=await mf.getQueueProducer('HINTS','background');
  const wrongScope=await producer.fetch('https://producer.example.invalid/internal/mlflow/delivery',{
    method:'POST',headers:{authorization:'Bearer '+tokenB,'content-type':'application/json'},
    body:JSON.stringify({id:entries[0].id,subscriber:entries[0].sub,revision:1,timestamp,body:body.toString('base64')})});
  assert.equal(wrongScope.status,401);
  assert.equal((await client.query('SELECT count(*)::int n FROM mlflow_delivery')).rows[0].n,0);
  for(const {sub,id} of entries) {
    const response=await producer.fetch('https://producer.example.invalid/internal/mlflow/delivery',{
      method:'POST',headers:{authorization:'Bearer '+token,'content-type':'application/json'},
      body:JSON.stringify({id,subscriber:sub,revision:1,timestamp,body:body.toString('base64')})});
    assert.equal(response.status,200);
    assert.equal(await syncTransportReceipt(d1,producer,scope,token,id),false);
    await queue.send({mlflowDeliveryId:id});
  }
  for(const {sub,id} of entries) {
    let row;
    for(let i=0;i<100;i++){row=(await client.query('SELECT d.scope,d.subscriber,d.revision,d.body,d.timestamp::text,d.outcome,d.epoch,r.outcome AS receipt FROM mlflow_delivery d LEFT JOIN mlflow_attempt_receipt r ON r.delivery_id=d.id AND r.epoch=d.epoch WHERE d.scope=$1 AND d.id=$2',[scope,id])).rows[0];if(row?.outcome==='success')break;await delay(100);}
    assert.equal(row.outcome,'success'); assert.equal(row.receipt,'success');
    assert.equal(row.scope,scope); assert.equal(row.subscriber,sub); assert.equal(row.revision,1);
    assert.deepEqual(row.body,body); assert.equal(row.timestamp,String(timestamp));
    assert.equal(await projectSettlement(d1,scopeB,id,event,sub,1,0,row.epoch,row.outcome),false);
    assert.equal(await projectSettlement(d1,row.scope,id,event,sub==='a'?'b':'a',1,0,row.epoch,row.outcome),false);
    assert.equal(await syncTransportReceipt(d1,producer,scope,tokenB,id),false);
    assert.equal(await syncTransportReceipt(d1,{fetch:async()=>new Response(null,{status:503})},scope,token,id),false);
    assert.equal(await syncTransportReceipt(d1,{fetch:async()=>{throw Error('injected outage')}},scope,token,id),false);
    assert.equal(await syncTransportReceipt(d1,{fetch:async()=>Response.json({...row,id,subscriber:sub==='a'?'b':'a'})},scope,token,id),false);
    assert.equal(await syncTransportReceipt(d1,{fetch:async()=>Response.json({...row,id,epoch:0})},scope,token,id),false);
    assert.equal(await syncTransportReceipt(d1,producer,scope,token,id),true);
    assert.equal(await syncTransportReceipt(d1,producer,scope,token,id),true);
    await markDispatched(d1,id);
    assert.equal(await projectSettlement(d1,row.scope,id,event,sub,1,0,row.epoch+1,'exhausted'),false);
    await queue.send({mlflowDeliveryId:id});
  }
  for(let i=0;i<100 && acknowledgements.length<4;i++) await delay(100);
  assert.equal(acknowledgements.length,4);
  assert.equal(received.length,2);
  assert.deepEqual(received.map(x=>x.id).sort(),entries.map(x=>x.id).sort());
  for(const {id,sub} of entries) {
    const calls=received.filter(x=>x.id===id);
    assert.equal(calls.length,1);
    assert.equal(calls[0].binding,sub);
    assert.deepEqual(calls[0].body,body);
  }
  assert.deepEqual(acknowledgements.filter(x=>x.terminal).map(x=>x.id).sort(),entries.map(x=>x.id).sort());
  assert.deepEqual(sqlite.prepare('SELECT outcome,dispatch FROM hook_receipts ORDER BY subscription_id').all().map(x=>({...x})),[{outcome:'success',dispatch:1},{outcome:'success',dispatch:1}]);
  const original=entries[0], replayToken='c'.repeat(43), activationToken='d'.repeat(43);
  await client.query("UPDATE mlflow_policy SET revision=2 WHERE scope=$1 AND subscriber='a'",[scope]);
  const post=(path,activation=activationToken)=>producer.fetch('https://producer.example.invalid/internal/mlflow/'+path,{
    method:'POST',headers:{authorization:'Bearer '+token,'x-mlflow-replay-authorization':'Bearer '+replayToken,
      'x-mlflow-activation-authorization':'Bearer '+activation,'content-type':'application/json'},body:JSON.stringify({id:original.id,command:'after-change'})});
  const prepared=await (await post('replay-prepare')).json();
  assert.equal((await post('replay-activate','e'.repeat(43))).status,403);
  await queue.send({mlflowDeliveryId:prepared.id});
  await delay(300);
  assert.equal((await client.query('SELECT active,epoch FROM mlflow_delivery WHERE id=$1',[prepared.id])).rows[0].active,false);
  assert.equal(received.filter(x=>x.id===prepared.id).length,0);
  assert.equal(await replayTransport(d1,producer,scope,token,replayToken,activationToken,original.id,'after-change'),null);
  sqlite.exec("INSERT INTO webhook_subscriptions VALUES ('a',2,'registered_model.created',1)");
  const interrupted={fetch:async request=>new URL(request.url).pathname.endsWith('/replay-activate') ? Promise.reject(Error('injected crash')) : producer.fetch(request)};
  assert.equal(await replayTransport(d1,interrupted,scope,token,replayToken,activationToken,original.id,'after-change'),null);
  assert.equal(sqlite.prepare('SELECT count(*) n FROM hook_replay_authorizations WHERE delivery_id=?').get(prepared.id).n,1);
  assert.equal((await client.query('SELECT active FROM mlflow_delivery WHERE id=$1',[prepared.id])).rows[0].active,false);
  const replay=await replayTransport(d1,producer,scope,token,replayToken,activationToken,original.id,'after-change');
  assert.equal(replay,prepared.id);
  assert.equal(await replayTransport(d1,producer,scope,token,replayToken,activationToken,original.id,'after-change'),replay);
  await queue.send({mlflowDeliveryId:replay});
  let replayRow;
  for(let i=0;i<100;i++){replayRow=(await client.query('SELECT outcome FROM mlflow_delivery WHERE id=$1',[replay])).rows[0];if(replayRow?.outcome==='success')break;await delay(100);}
  assert.equal(replayRow.outcome,'success');
  assert.equal(await syncTransportReceipt(d1,producer,scope,token,replay),true);
  assert.equal(sqlite.prepare('SELECT outcome FROM hook_receipts WHERE delivery_id=?').get(replay).outcome,'success');
  assert.equal(received.filter(x=>x.id===replay && x.binding==='a' && x.body.equals(body)).length,1);
  // Demonstrate the unresolved cross-database race without waking the row:
  // Tenjin policy changes after its check, just before remote activation.
  const policyRace={fetch:async request=>{
    if(new URL(request.url).pathname.endsWith('/replay-activate')) sqlite.exec("INSERT INTO webhook_subscriptions VALUES ('a',3,'registered_model.created',0)");
    return producer.fetch(request);
  }};
  const raced=await replayTransport(d1,policyRace,scope,token,replayToken,activationToken,original.id,'policy-race');
  assert.ok(raced);
  assert.equal((await client.query('SELECT active FROM mlflow_delivery WHERE id=$1',[raced])).rows[0].active,true);
  assert.equal(sqlite.prepare("SELECT enabled FROM webhook_subscriptions WHERE id='a' ORDER BY revision DESC LIMIT 1").get().enabled,0);
  console.log('PASS fixture guard and recovery; OBSERVED unresolved stale-authorization activation race');
} finally {
  sqlite.close();
  try { if(mf) await mf.dispose(); }
  finally {
    try { await client.end(); }
    finally { try {if(created) await admin.query(`DROP DATABASE ${database}`);} finally {await admin.end();} }
  }
}
