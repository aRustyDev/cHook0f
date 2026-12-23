import assert from 'node:assert/strict';
import {mlflowStore} from './mlflow-store.mjs';
import {dispatchMlflow} from './mlflow-dispatch.mjs';
import {pathToFileURL} from 'node:url';
import {resolve} from 'node:path';
import {randomUUID,createHmac} from 'node:crypto';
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
const scope='01000000-0000-4000-8000-000000000001', scopeB='01000000-0000-4000-8000-000000000002';
try {
  await admin.connect(); await admin.query(`CREATE DATABASE ${database}`); created=true;
  await client.connect();
  await client.query(readFileSync(new URL('./mlflow-store.sql',import.meta.url),'utf8'));
  const token='a'.repeat(43), tokenB='b'.repeat(43), receiver='https://mlflow-receiver.example.invalid/fixture', receiverB='https://mlflow-receiver.example.invalid/fixture-b';
  for(const sub of ['a','b']) await client.query('INSERT INTO mlflow_policy(scope,subscriber,revision,enabled,receiver,signing_key_ref) VALUES ($1,$2,1,true,$3,NULL)',[scope,sub,sub==='b'?receiverB:receiver]);
  const received=[], acknowledgements=[], failIds=new Set();
  const key=Buffer.alloc(32,7).toString('base64');
  await client.query("UPDATE mlflow_policy SET signing_key_ref='fixture-key' WHERE scope=$1 AND subscriber='a'",[scope]);
  const worker = name => ({name,modules:true,script:readFileSync(process.env.MLFLOW_BUILD_DIR+'/'+name+'.js','utf8'),compatibilityDate,compatibilityFlags,
    hyperdrives:{ORIGIN:target.href}});
  const options=convertV4MiniflareOptions({workers:[
    {...worker('mlflow-start-verifier'),bindings:{MLFLOW_LOCAL_FIXTURE:'1',MLFLOW_SCOPE:scope,TRANSPORT_START_TOKEN:'v'.repeat(43)}},
    {...worker('producer'),bindings:{SCOPE_A:scope,SCOPE_B:scopeB,PRODUCER_TOKEN_A:token,PRODUCER_TOKEN_B:tokenB,MLFLOW_REPLAY_TOKEN:'c'.repeat(43),MLFLOW_ACTIVATION_TOKEN:'d'.repeat(43),MLFLOW_LOCAL_FIXTURE:'1',MLFLOW_SCOPE:scope,MLFLOW_SEND_BUDGET:'3'}},
    {...worker('background'),bindings:{MLFLOW_LOCAL_FIXTURE:'1',MLFLOW_SCOPE:scope,TENJIN_PERMIT_TOKEN:'p'.repeat(43),MLFLOW_RECEIVER_URL:receiver,MLFLOW_RECEIVER_URL_B:receiverB,MLFLOW_SECONDARY_SUBSCRIBER:'b',MLFLOW_SIGNER_URL:'https://mlflow-signer.example.invalid/v1/secret/data/fixture',MLFLOW_SIGNER_REF:'fixture-key',MLFLOW_SIGNER_VERSION:'1',SIGNER_TOKEN:'fixture'},
      queueProducers:{HINTS:'fixture-hints'},queueConsumers:{'fixture-hints':{maxBatchSize:1,maxBatchTimeout:1,maxRetries:1}},
      serviceBindings:{TENJIN_PERMIT:'tenjin-permit',async SIGNER(){return Response.json({data:{data:{key},metadata:{version:1}}},{headers:{'cache-control':'no-store'}});},async RECEIVER(request){received.push({binding:'a',body:Buffer.from(await request.arrayBuffer()),id:request.headers.get('x-mlflow-delivery-id'),timestamp:request.headers.get('x-mlflow-timestamp'),signature:request.headers.get('x-mlflow-signature')});return new Response(null,{status:failIds.has(request.headers.get('x-mlflow-delivery-id'))?503:204});},
        async RECEIVER_B(request){received.push({binding:'b',body:Buffer.from(await request.arrayBuffer()),id:request.headers.get('x-mlflow-delivery-id'),signature:request.headers.get('x-mlflow-signature')});return new Response(null,{status:204});},
        async MLFLOW_ACK_RECEIPT(request){acknowledgements.push(await request.json());return new Response(null,{status:204});}}},
  ]});
  const modules=['core/hook-permit-worker.mjs','core/hook-transport-permit.mjs','core/hook-state.mjs','observability.mjs'];
  options.workers.push({config:{name:'tenjin-permit',compatibilityDate,compatibilityFlags,
    manifest:{mainModule:modules[0],modules:Object.fromEntries(modules.map(name=>[name,
      {type:'esm',contents:readFileSync(root+'/workers/'+name,'utf8')}]))},
    env:{DB:{type:'d1',id:'local-hook-permits'},TRANSPORT_START:{type:'worker',worker:'mlflow-start-verifier'},
      MLFLOW_LOCAL_FIXTURE:{type:'text',value:'1'},MLFLOW_SCOPE:{type:'text',value:scope},
      TENJIN_PERMIT_TOKEN:{type:'text',value:'p'.repeat(43)},TRANSPORT_START_TOKEN:{type:'text',value:'v'.repeat(43)}}}});
  mf=new Miniflare(options);
  const d1=await mf.getD1Database('DB','tenjin-permit');
  for (const file of ['schema','tracking','artifacts','registry','migrations/0004_local_transactions',
    'migrations/0007_hook_receipts','migrations/0011_hook_transport_projection',
    'migrations/0013_hook_replay_authorizations','migrations/0014_hook_send_permits']) {
    const sql=readFileSync(root+'/workers/core/'+file+'.sql','utf8').replace(/^--.*$/gm,'');
    for (const part of sql.match(/\s*CREATE TRIGGER[\s\S]*?\nEND;|[^;]+;/g) ?? []) {
      if (part.trim()) await d1.prepare(part).run();
    }
  }
  await d1.prepare("INSERT INTO webhook_subscriptions VALUES ('a',1,'registered_model.created',1),('b',1,'registered_model.created',1)").run();
  await d1.prepare("INSERT INTO registered_models(name,created_at,actor_id) VALUES ('fixture',1,'fixture')").run();
  const snapshot=await d1.prepare('SELECT event_id,event_type,payload,occurred_at FROM hook_event_snapshots').first();
  const event=snapshot.event_id;
  const timestamp=Math.floor(Date.parse(snapshot.occurred_at)/1000);
  assert.ok(Number.isSafeInteger(timestamp) && timestamp>1);
  assert.equal(snapshot.event_type,'registered_model.created');
  const body=Buffer.from(JSON.stringify({entity:'registered_model',action:'created',timestamp:snapshot.occurred_at,
    data:{name:JSON.parse(snapshot.payload).name,tags:{},description:''}}));
  assert.equal(JSON.parse(body).data.name,'fixture');
  const entries=[];
  for(const sub of ['a','b']) {
    const row=await admit(d1,event,sub,1);
    assert.equal(await bindTransport(d1,scope,row.delivery_id,event,sub,1),true);
    entries.push({sub,id:row.delivery_id});
  }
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
      body:JSON.stringify({id,subscriber:sub,revision:1,timestamp,body:body.toString('base64'),signingKeyRef:sub==='a'?'fixture-key':null})});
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
    if(sub==='a') assert.equal(calls[0].signature,'v1,'+createHmac('sha256',key).update(`${id}.${calls[0].timestamp}.`).update(body).digest('base64'));
    else assert.equal(calls[0].signature,null);
  }
  assert.deepEqual(acknowledgements.filter(x=>x.terminal).map(x=>x.id).sort(),entries.map(x=>x.id).sort());
  assert.deepEqual((await d1.prepare('SELECT outcome,dispatch FROM hook_receipts ORDER BY subscription_id').all()).results,[{outcome:'success',dispatch:1},{outcome:'success',dispatch:1}]);
  assert.equal((await d1.prepare('SELECT count(*) n FROM hook_send_permits').first()).n,2);
  assert.equal((await client.query('SELECT count(*)::int n FROM mlflow_attempt_start WHERE send_authorized_at IS NOT NULL')).rows[0].n,2);
  console.log('PASS signed and unsigned bound Worker permits, exact bytes, late mark, duplicate and terminal projection');

  // Stop at explicit interleavings, without timers or a public test endpoint.
  // These probes invoke the same bound Workers against the same two ledgers.
  const permitWorker=await mf.getWorker('tenjin-permit');
  const checkWorker=await mf.getWorker('mlflow-start-verifier');
  const store=mlflowStore(client);
  const now=()=>Math.floor(Date.now()/1000);
  const permit=(attempt,credential='p'.repeat(43))=>permitWorker.fetch('https://tenjin-permit.example.invalid/start',{
    method:'POST',headers:{authorization:'Bearer '+credential,'content-type':'application/json'},
    body:JSON.stringify({scope,id:attempt.id,epoch:attempt.epoch})});
  const startProbe=async (label,overrides={},subscription='a')=>{
    await d1.prepare("INSERT INTO registered_models(name,created_at,actor_id) VALUES (?,1,'fixture')").bind(label).run();
    const snap=await d1.prepare("SELECT * FROM hook_event_snapshots WHERE json_extract(payload,'$.name')=?").bind(label).first();
    const {delivery_id:id}=await admit(d1,snap.event_id,subscription,1);
    assert.equal(await bindTransport(d1,scope,id,snap.event_id,subscription,1),true);
    const payload=Buffer.from(JSON.stringify({entity:'registered_model',action:'created',timestamp:snap.occurred_at,
      data:{name:label,tags:{},description:''}}));
    await store.admit(scope,{id,subscriber:subscription,revision:1,body:payload,timestamp:Math.floor(Date.parse(snap.occurred_at)/1000),signingKeyRef:subscription==='a'?'fixture-key':null,...overrides});
    const claim=await store.claim(scope,id,now(),now()+30);
    return store.start(scope,id,claim.epoch,now());
  };
  assert.equal((await checkWorker.fetch('https://mlflow-start.example.invalid/check',{
    method:'POST',headers:{authorization:'Bearer '+'p'.repeat(43)},body:'{}'})).status,403);
  // Use only bounded labels, timings and counts. Distinguish a verifier
  // outage from a policy denial without treating a 503 as a passing denial.
  const denialProbe=async (attempt,label,expected,response,start=performance.now())=>{
    const {status}=response ?? await permit(attempt);
    const elapsedMs=Math.round(performance.now()-start);
    const permits=await d1.prepare('SELECT count(*) n FROM hook_send_permits WHERE delivery_id=?')
      .bind(attempt.id).first();
    const {rows:[row]}=await client.query(
      'SELECT send_authorized_at IS NOT NULL AS sent FROM mlflow_attempt_start WHERE delivery_id=$1 AND epoch=$2',
      [attempt.id,attempt.epoch]);
    const deliveries=received.filter(record=>record.id===attempt.id).length;
    console.log(JSON.stringify({probe:label,status,elapsedMs,permits:permits.n,sent:row?.sent,deliveries}));
    assert.equal(permits.n,0,label);
    assert.equal(row?.sent,false,label);
    assert.equal(deliveries,0,label);
    assert.equal(status,expected,label);
  };
  for (const [label,change] of [['altered',{body:Buffer.from('{}')}],['wrong-sub',{subscriber:'b'}],['wrong-time',{timestamp:1}]]) {
    const attempt=await startProbe(label,change);
    await denialProbe(attempt,label,403);
  }
  if (process.env.MLFLOW_LOCAL_PERMIT_LOCK==='1') {
    // Isolate contention to this run's disposable database. Require proof
    // that the read actually waited on our lock before attributing a 503.
    const attempt=await startProbe('blocked-read',{timestamp:1});
    await client.query('BEGIN');
    const waitForRead=async ()=>{
      for (let i=0;i<100;i++) {
        const {rows:[wait]}=await client.query(`SELECT EXISTS (
          SELECT 1 FROM pg_locks WHERE relation='mlflow_attempt_start'::regclass
            AND database=(SELECT oid FROM pg_database WHERE datname=current_database())
            AND mode='AccessShareLock' AND NOT granted AND pg_backend_pid()=ANY(pg_blocking_pids(pid))
        ) AS blocked`);
        if (wait.blocked) return true;
        await delay(10);
      }
      return false;
    };
    let response, blocked, start;
    try {
      await client.query("SET LOCAL idle_in_transaction_session_timeout='8s'");
      await client.query('LOCK TABLE mlflow_attempt_start IN ACCESS EXCLUSIVE MODE NOWAIT');
      start=performance.now();
      // Observe both promises immediately, even if the binding fails before
      // the first lock sample. Finish sampling before releasing the fixture.
      const [reply,wait]=await Promise.allSettled([permit(attempt),waitForRead()]);
      assert.equal(reply.status,'fulfilled','permit binding rejected');
      assert.equal(wait.status,'fulfilled','lock observation failed');
      response=reply.value;
      blocked=wait.value;
    } finally {
      await client.query('ROLLBACK');
    }
    assert.equal(blocked,true,'expected a waiting verifier read');
    await denialProbe(attempt,'blocked-read',503,response,start);
    await denialProbe(attempt,'after-release',403);
  }
  const attempt=await startProbe('one-use');
  assert.equal((await permit(attempt,'v'.repeat(43))).status,403);
  assert.equal((await permit({...attempt,epoch:attempt.epoch+1})).status,403);
  assert.equal((await permit(attempt)).status,204);
  assert.equal((await permit(attempt)).status,403);
  await client.query("UPDATE mlflow_policy SET enabled=false WHERE scope=$1 AND subscriber='a'",[scope]);
  assert.equal(await store.authorizeSend(scope,attempt,now()),false);
  await client.query("UPDATE mlflow_policy SET enabled=true WHERE scope=$1 AND subscriber='a'",[scope]);
  const stale=await startProbe('replaced');
  assert.equal((await permit(stale)).status,204);
  await client.query('UPDATE mlflow_delivery SET lease_until=0 WHERE id=$1',[stale.id]);
  const replacement=await store.claim(scope,stale.id,now(),now()+30);
  assert.equal(await store.authorizeSend(scope,stale,now()),false);
  const fresh=await store.start(scope,stale.id,replacement.epoch,now());
  assert.equal((await permit(fresh)).status,204);
  assert.equal(await store.authorizeSend(scope,fresh,now()),true);
  assert.equal(await store.authorizeSend(scope,fresh,now()),false);
  const revoked=await startProbe('revoked',{},'b');
  await d1.prepare("INSERT INTO webhook_subscriptions VALUES ('b',2,'registered_model.created',0)").run();
  assert.equal(await store.currentStart(scope,revoked.id,revoked.epoch,now()),true);
  assert.equal((await permit(revoked)).status,403);
  assert.equal((await d1.prepare('SELECT count(*) n FROM hook_send_permits').first()).n,5);
  assert.equal(received.length,2);
  console.log('PASS private identity, committed payload, single-use epochs, transport withdrawal and replacement');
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
  await d1.prepare("INSERT INTO webhook_subscriptions VALUES ('a',2,'registered_model.created',1)").run();
  const interrupted={fetch:async request=>new URL(request.url).pathname.endsWith('/replay-activate') ? Promise.reject(Error('injected crash')) : producer.fetch(request)};
  assert.equal(await replayTransport(d1,interrupted,scope,token,replayToken,activationToken,original.id,'after-change'),null);
  assert.equal((await d1.prepare('SELECT count(*) n FROM hook_replay_authorizations WHERE delivery_id=?').bind(prepared.id).first()).n,1);
  assert.equal((await client.query('SELECT active FROM mlflow_delivery WHERE id=$1',[prepared.id])).rows[0].active,false);
  assert.equal(await replayTransport(d1,producer,scope,token,replayToken,activationToken,original.id,'after-change'),null);
  await queue.send({mlflowDeliveryId:prepared.id});
  await delay(300);
  assert.equal((await client.query('SELECT active,epoch FROM mlflow_delivery WHERE id=$1',[prepared.id])).rows[0].active,false);
  assert.equal(received.filter(x=>x.id===prepared.id).length,0);
  const policyRace={fetch:async request=>{
    if(new URL(request.url).pathname.endsWith('/replay-activate')) await d1.prepare("INSERT INTO webhook_subscriptions VALUES ('a',3,'registered_model.created',0)").run();
    return producer.fetch(request);
  }};
  assert.equal(await replayTransport(d1,policyRace,scope,token,replayToken,activationToken,original.id,'policy-race'),null);
  assert.equal((await d1.prepare("SELECT enabled FROM webhook_subscriptions WHERE id='a' ORDER BY revision DESC LIMIT 1").first()).enabled,0);
  assert.equal((await permit({id:prepared.id,epoch:1})).status,403);
  assert.equal((await d1.prepare('SELECT count(*) n FROM hook_send_permits').first()).n,5);
  assert.equal(received.length,2);
  console.log('PASS fixture replay remains disabled across policy changes');

  // A Queue hint and a denied permit are not receiver sends. Three actual
  // authorized sends consume this delivery's configured budget exactly once.
  await d1.prepare("INSERT INTO webhook_subscriptions VALUES ('c',1,'registered_model.created',1)").run();
  await client.query('INSERT INTO mlflow_policy(scope,subscriber,revision,enabled,receiver) VALUES ($1,$2,1,true,$3)',[scope,'c',receiver]);
  await d1.prepare("INSERT INTO registered_models(name,created_at,actor_id) VALUES ('budget',1,'fixture')").run();
  const budgetSnap=await d1.prepare("SELECT * FROM hook_event_snapshots WHERE json_extract(payload,'$.name')='budget'").first();
  const budgetId=(await admit(d1,budgetSnap.event_id,'c',1)).delivery_id;
  assert.equal(await bindTransport(d1,scope,budgetId,budgetSnap.event_id,'c',1),true);
  const budgetBody=Buffer.from(JSON.stringify({entity:'registered_model',action:'created',timestamp:budgetSnap.occurred_at,data:{name:'budget',tags:{},description:''}}));
  const admitted=await producer.fetch('https://producer.example.invalid/internal/mlflow/delivery',{
    method:'POST',headers:{authorization:'Bearer '+token,'content-type':'application/json'},
    body:JSON.stringify({id:budgetId,subscriber:'c',revision:1,timestamp:Math.floor(Date.parse(budgetSnap.occurred_at)/1000),body:budgetBody.toString('base64')})});
  assert.equal(admitted.status,200);
  assert.equal((await client.query('SELECT send_limit FROM mlflow_delivery WHERE id=$1',[budgetId])).rows[0].send_limit,3);
  const deniedClaim=await store.claim(scope,budgetId,now(),now()+30);
  assert.ok(await store.start(scope,budgetId,deniedClaim.epoch,now()));
  assert.equal(await store.settle(scope,budgetId,deniedClaim.epoch,now(),'pending',1,'permit_unavailable'),true);
  assert.equal((await client.query('SELECT count(*)::int n FROM mlflow_attempt_start WHERE delivery_id=$1 AND send_authorized_at IS NOT NULL',[budgetId])).rows[0].n,0);
  failIds.add(budgetId);
  for(let n=1;n<=3;n++) {
    await client.query('UPDATE mlflow_delivery SET due_at=0,hint_after=0 WHERE id=$1',[budgetId]);
    await queue.send({mlflowDeliveryId:budgetId});
    for(let i=0;i<100;i++) {
      const {rows:[r]}=await client.query('SELECT outcome,lease_until FROM mlflow_delivery WHERE id=$1',[budgetId]);
      if(Number(r.lease_until)===0 && received.filter(x=>x.id===budgetId).length===n) break;
      await delay(100);
    }
    const {rows:[r]}=await client.query('SELECT outcome FROM mlflow_delivery WHERE id=$1',[budgetId]);
    assert.equal(r.outcome,n===3?'exhausted':'pending');
    assert.equal((await client.query('SELECT count(*)::int n FROM mlflow_attempt_start WHERE delivery_id=$1 AND send_authorized_at IS NOT NULL',[budgetId])).rows[0].n,n);
  }
  await queue.send({mlflowDeliveryId:budgetId}); await delay(300);
  assert.equal(received.filter(x=>x.id===budgetId).length,3);
  const {rows:[final]}=await client.query('SELECT epoch,outcome FROM mlflow_delivery WHERE id=$1',[budgetId]);
  assert.equal(await store.deadLetter(scope,budgetId,final.epoch,now()),false);
  assert.equal((await client.query('SELECT count(*)::int n FROM mlflow_attempt_receipt WHERE delivery_id=$1 AND epoch=$2',[budgetId,final.epoch])).rows[0].n,1);
  assert.equal(await syncTransportReceipt(d1,producer,scope,token,budgetId),true);
  assert.equal((await d1.prepare('SELECT outcome FROM hook_receipts WHERE delivery_id=?').bind(budgetId).first()).outcome,'exhausted');
  console.log('PASS configured three-send budget, denied permit and duplicate hint uncharged, one exhausted receipt and late DLQ');

  // A crash after the last committed send authorization is ambiguous. On
  // lease expiry the repair claim closes the budget, never starting again.
  await d1.prepare("INSERT INTO registered_models(name,created_at,actor_id) VALUES ('last-lost',1,'fixture')").run();
  const lostSnap=await d1.prepare("SELECT * FROM hook_event_snapshots WHERE json_extract(payload,'$.name')='last-lost'").first();
  const lostId=(await admit(d1,lostSnap.event_id,'c',1)).delivery_id;
  assert.equal(await bindTransport(d1,scope,lostId,lostSnap.event_id,'c',1),true);
  const lostBody=Buffer.from(JSON.stringify({entity:'registered_model',action:'created',timestamp:lostSnap.occurred_at,data:{name:'last-lost',tags:{},description:''}}));
  await store.admit(scope,{id:lostId,subscriber:'c',revision:1,body:lostBody,timestamp:Math.floor(Date.parse(lostSnap.occurred_at)/1000),sendBudget:1});
  const lostClaim=await store.claim(scope,lostId,now(),now()+30);
  const lostStart=await store.start(scope,lostId,lostClaim.epoch,now());
  assert.equal((await permit(lostStart)).status,204);
  assert.equal(await store.authorizeSend(scope,lostStart,now()),true);
  await client.query("UPDATE mlflow_delivery SET lease_until=0,last_result='retryable_http' WHERE id=$1",[lostId]);
  assert.equal(await store.claim(scopeB,lostId,now(),now()+30),null);
  assert.equal((await client.query('SELECT outcome FROM mlflow_delivery WHERE id=$1',[lostId])).rows[0].outcome,'pending');
  assert.equal(await store.claim(scope,lostId,now(),now()+30),null);
  const recovered=(await client.query('SELECT outcome,last_result FROM mlflow_delivery WHERE id=$1',[lostId])).rows[0];
  assert.deepEqual(recovered,{outcome:'exhausted',last_result:'ambiguous'});
  assert.equal(await store.settle(scope,lostId,lostStart.epoch,now(),'success',null,'success'),false);
  assert.equal(await store.deadLetter(scope,lostId,lostStart.epoch,now()),false);
  assert.equal((await client.query('SELECT count(*)::int n FROM mlflow_attempt_receipt WHERE delivery_id=$1',[lostId])).rows[0].n,1);
  assert.equal(await syncTransportReceipt(d1,producer,scope,token,lostId),true);
  console.log('PASS expired final authorization recovers once as ambiguous exhaustion, fenced by scope and epoch');

  // Run a real Queue consumer after Tenjin withdraws the subscription. The
  // fixture's PostgreSQL policy remains enabled throughout this case.
  await d1.prepare("INSERT INTO webhook_subscriptions VALUES ('d',1,'registered_model.created',1)").run();
  await client.query('INSERT INTO mlflow_policy(scope,subscriber,revision,enabled,receiver) VALUES ($1,$2,1,true,$3)',[scope,'d',receiver]);
  await d1.prepare("INSERT INTO registered_models(name,created_at,actor_id) VALUES ('wake-withdrawn',1,'fixture')").run();
  const wakeSnapshot=await d1.prepare("SELECT * FROM hook_event_snapshots WHERE json_extract(payload,'$.name')='wake-withdrawn'").first();
  const wakeId=(await admit(d1,wakeSnapshot.event_id,'d',1)).delivery_id;
  assert.equal(await bindTransport(d1,scope,wakeId,wakeSnapshot.event_id,'d',1),true);
  const wakeBody=Buffer.from(JSON.stringify({entity:'registered_model',action:'created',timestamp:wakeSnapshot.occurred_at,
    data:{name:'wake-withdrawn',tags:{},description:''}}));
  const wakeAdmitted=await producer.fetch('https://producer.example.invalid/internal/mlflow/delivery',{
    method:'POST',headers:{authorization:'Bearer '+token,'content-type':'application/json'},
    body:JSON.stringify({id:wakeId,subscriber:'d',revision:1,timestamp:Math.floor(Date.parse(wakeSnapshot.occurred_at)/1000),body:wakeBody.toString('base64')})});
  assert.equal(wakeAdmitted.status,200);
  await d1.prepare("UPDATE webhook_subscriptions SET enabled=0 WHERE id='d' AND revision=1").run();
  await queue.send({mlflowDeliveryId:wakeId});
  for (let i=0;i<100 && !acknowledgements.some(item=>item.id===wakeId);i++) await delay(100);
  assert.ok(acknowledgements.some(item=>item.id===wakeId && item.outcome==='pending'));
  const held=(await client.query('SELECT d.outcome,d.last_result,d.lease_until,(SELECT count(*)::int FROM mlflow_attempt_start s WHERE s.delivery_id=d.id AND s.send_authorized_at IS NOT NULL) AS authorized FROM mlflow_delivery d WHERE d.id=$1',[wakeId])).rows[0];
  assert.equal(held.outcome,'pending');
  assert.equal(held.last_result,'permit_unavailable');
  assert.equal(Number(held.lease_until),0);
  assert.equal(held.authorized,0);
  assert.equal((await d1.prepare('SELECT count(*) n FROM hook_send_permits WHERE delivery_id=?').bind(wakeId).first()).n,0);
  assert.equal(received.filter(record=>record.id===wakeId).length,0);
  // Restore the fixture's original grant and retry the pending delivery.
  await d1.prepare("UPDATE webhook_subscriptions SET enabled=1 WHERE id='d' AND revision=1").run();
  await client.query('UPDATE mlflow_delivery SET due_at=0,hint_after=0 WHERE id=$1',[wakeId]);
  await queue.send({mlflowDeliveryId:wakeId});
  for (let i=0;i<100;i++) {
    const {rows:[row]}=await client.query('SELECT outcome FROM mlflow_delivery WHERE id=$1',[wakeId]);
    if (row.outcome==='success') break;
    await delay(100);
  }
  assert.equal((await client.query('SELECT outcome FROM mlflow_delivery WHERE id=$1',[wakeId])).rows[0].outcome,'success');
  assert.equal(received.filter(record=>record.id===wakeId).length,1);
  assert.equal(await syncTransportReceipt(d1,producer,scope,token,wakeId),true);
  assert.equal((await d1.prepare('SELECT outcome FROM hook_receipts WHERE delivery_id=?').bind(wakeId).first()).outcome,'success');
  await queue.send({mlflowDeliveryId:wakeId});
  for (let i=0;i<100 && acknowledgements.filter(item=>item.id===wakeId).length<3;i++) await delay(100);
  assert.ok(acknowledgements.some(item=>item.id===wakeId && item.terminal));
  assert.equal(received.filter(record=>record.id===wakeId).length,1);
  console.log('PASS real Queue wakeup with withdrawn Tenjin grant, bounded denial and single restored effect');

  // Force the other cutoff: the D1 permit commits, then transport policy
  // withdrawal commits before the PostgreSQL send authorization.
  await d1.prepare("INSERT INTO webhook_subscriptions VALUES ('e',1,'registered_model.created',1)").run();
  await client.query('INSERT INTO mlflow_policy(scope,subscriber,revision,enabled,receiver) VALUES ($1,$2,1,true,$3)',[scope,'e',receiver]);
  await d1.prepare("INSERT INTO registered_models(name,created_at,actor_id) VALUES ('policy-after-permit',1,'fixture')").run();
  const raceSnapshot=await d1.prepare("SELECT * FROM hook_event_snapshots WHERE json_extract(payload,'$.name')='policy-after-permit'").first();
  const raceId=(await admit(d1,raceSnapshot.event_id,'e',1)).delivery_id;
  assert.equal(await bindTransport(d1,scope,raceId,raceSnapshot.event_id,'e',1),true);
  const raceBody=Buffer.from(JSON.stringify({entity:'registered_model',action:'created',timestamp:raceSnapshot.occurred_at,
    data:{name:'policy-after-permit',tags:{},description:''}}));
  await store.admit(scope,{id:raceId,subscriber:'e',revision:1,body:raceBody,timestamp:Math.floor(Date.parse(raceSnapshot.occurred_at)/1000)});
  const raceClaim=await store.claim(scope,raceId,now(),now()+30);
  let raceEffects=0;
  let permitCommits=0;
  const raceEnv={MLFLOW_SCOPE:scope,MLFLOW_RECEIVER_URL:receiver,TENJIN_PERMIT_TOKEN:'p'.repeat(43),
    RECEIVER:{async fetch(){raceEffects++;return new Response(null,{status:204});}},
    TENJIN_PERMIT:{async fetch(url,init){
      const response=await permitWorker.fetch(url,init);
      assert.equal(response.status,204);
      permitCommits++;
      await client.query("UPDATE mlflow_policy SET enabled=false WHERE scope=$1 AND subscriber='e'",[scope]);
      return response;
    }}};
  assert.deepEqual(await dispatchMlflow({store,attempt:raceClaim,env:raceEnv,clock:Date.now}),{outcome:'held'});
  assert.equal(permitCommits,1);
  assert.equal((await d1.prepare('SELECT count(*) n FROM hook_send_permits WHERE delivery_id=?').bind(raceId).first()).n,1);
  assert.equal((await client.query('SELECT count(*)::int n FROM mlflow_attempt_start WHERE delivery_id=$1 AND send_authorized_at IS NOT NULL',[raceId])).rows[0].n,0);
  assert.equal(raceEffects,0);
  // A new fenced attempt is admitted after approval returns. The original
  // attempt must remain unable to obtain transport authorization.
  await client.query("UPDATE mlflow_policy SET enabled=true WHERE scope=$1 AND subscriber='e'",[scope]);
  await client.query('UPDATE mlflow_delivery SET lease_until=0 WHERE id=$1',[raceId]);
  const retryClaim=await store.claim(scope,raceId,now(),now()+30);
  assert.ok(retryClaim.epoch>raceClaim.epoch);
  raceEnv.TENJIN_PERMIT={fetch:(url,init)=>permitWorker.fetch(url,init)};
  assert.deepEqual(await dispatchMlflow({store,attempt:retryClaim,env:raceEnv,clock:Date.now}),{outcome:'success',settled:true,status:204});
  assert.equal(raceEffects,1);
  assert.equal((await client.query('SELECT count(*)::int n FROM mlflow_attempt_start WHERE delivery_id=$1 AND send_authorized_at IS NOT NULL',[raceId])).rows[0].n,1);
  assert.equal(await syncTransportReceipt(d1,producer,scope,token,raceId),true);
  assert.equal((await d1.prepare('SELECT outcome FROM hook_receipts WHERE delivery_id=?').bind(raceId).first()).outcome,'success');
  console.log('PASS committed Tenjin permit followed by transport withdrawal and fenced recovery');

  // Drop the reply only after the real private Worker has committed the D1
  // permit. A retry must still reserve a new epoch and pay for just one send.
  await d1.prepare("INSERT INTO registered_models(name,created_at,actor_id) VALUES ('lost-permit-ack',1,'fixture')").run();
  const ackSnap=await d1.prepare("SELECT * FROM hook_event_snapshots WHERE json_extract(payload,'$.name')='lost-permit-ack'").first();
  const ackId=(await admit(d1,ackSnap.event_id,'e',1)).delivery_id;
  assert.equal(await bindTransport(d1,scope,ackId,ackSnap.event_id,'e',1),true);
  const ackBody=Buffer.from(JSON.stringify({entity:'registered_model',action:'created',timestamp:ackSnap.occurred_at,
    data:{name:'lost-permit-ack',tags:{},description:''}}));
  await store.admit(scope,{id:ackId,subscriber:'e',revision:1,body:ackBody,timestamp:Math.floor(Date.parse(ackSnap.occurred_at)/1000)});
  const ackFirst=await store.claim(scope,ackId,now(),now()+30);
  const effects=[];
  let committed=0;
  const ackEnv={...raceEnv,RECEIVER:{async fetch(url,init){
    effects.push(new Headers(init.headers).get('x-mlflow-delivery-id'));
    return new Response(null,{status:204});
  }},TENJIN_PERMIT:{async fetch(url,init){
    const response=await permitWorker.fetch(url,init);
    if(response.status===204 && ++committed===1) throw Error('fixture lost reply');
    return response;
  }}};
  const sendCount=async()=> (await client.query(
    'SELECT count(*)::int n FROM mlflow_attempt_start WHERE delivery_id=$1 AND send_authorized_at IS NOT NULL',[ackId])).rows[0].n;
  const doDispatch=attempt=>dispatchMlflow({store,attempt,env:ackEnv,clock:Date.now,random:()=>0});
  assert.deepEqual(await doDispatch(ackFirst),{outcome:'pending',settled:true,permitUnavailable:true});
  assert.equal(committed,1);
  assert.equal((await d1.prepare('SELECT count(*) n FROM hook_send_permits WHERE delivery_id=?').bind(ackId).first()).n,1);
  const afterLoss=(await client.query('SELECT due_at,last_result FROM mlflow_delivery WHERE id=$1',[ackId])).rows[0];
  assert.equal(afterLoss.last_result,'permit_unavailable');
  const due=Number(afterLoss.due_at);
  assert.equal(await store.claim(scope,ackId,due-1,due+30),null);
  assert.equal(await sendCount(),0);
  assert.deepEqual(effects,[]);
  await delay(Math.max(0,due*1000-Date.now()+10));
  const ackRetry=await store.claim(scope,ackId,now(),now()+30);
  assert.ok(ackRetry.epoch>ackFirst.epoch);
  assert.deepEqual(await doDispatch(ackFirst),{outcome:'held'});
  assert.deepEqual(await doDispatch(ackRetry),{outcome:'success',settled:true,status:204});
  assert.equal(committed,2);
  assert.equal(await sendCount(),1);
  assert.deepEqual(effects,[ackId]);
  assert.equal(await syncTransportReceipt(d1,producer,scope,token,ackId),true);
  assert.equal((await d1.prepare('SELECT outcome FROM hook_receipts WHERE delivery_id=?').bind(ackId).first()).outcome,'success');
  console.log(JSON.stringify({event:'permit_ack_recovery',permits:committed,authorized:1,received:effects.length,
    staleHeld:true,earlyHeld:true,terminal:'success'}));



} finally {
  try { if(mf) await mf.dispose(); }
  finally {
    try { await client.end(); }
    finally { try {if(created) await admin.query(`DROP DATABASE ${database}`);} finally {await admin.end();} }
  }
}
