// Exercises the actual producer and background module entrypoints locally.
import assert from 'node:assert/strict';
import {randomUUID,createHmac} from 'node:crypto';
import {readFileSync} from 'node:fs';
import {setTimeout as delay} from 'node:timers/promises';
import pg from 'pg';
import producer from './producer.mjs';
import background from './background.mjs';
import {mlflowStore} from './mlflow-store.mjs';
import {dispatchMlflow} from './mlflow-dispatch.mjs';

if (process.env.TENJIN_R2_LIVE !== '0' || !process.env.LOCAL_POSTGRES_URL) throw Error('local fixture settings required');
const target = new URL(process.env.LOCAL_POSTGRES_URL);
if (target.protocol !== 'postgresql:' || target.hostname !== '127.0.0.1' || target.pathname !== '/fixture' || target.search || target.hash) throw Error('disposable loopback database without URL options required');
const schema = 'fixture_' + randomUUID().replaceAll('-','');
const client = new pg.Client({connectionString:process.env.LOCAL_POSTGRES_URL});
const connection = new URL(process.env.LOCAL_POSTGRES_URL);
connection.searchParams.set('options',`-c search_path=${schema}`);
const control = new pg.Client({connectionString:connection.href});
let created = false;
try {
  await client.connect();
  await client.query(`CREATE SCHEMA ${schema}`); created = true;
  await client.query(`SET search_path TO ${schema}`);
  await client.query(readFileSync(new URL('./mlflow-store.sql',import.meta.url),'utf8'));
  await client.query(readFileSync(new URL('../outbound-local/origin.sql',import.meta.url),'utf8'));
  await control.connect();
  await control.query("SET statement_timeout='2s'");
  const scope = '01000000-0000-4000-8000-000000000001';
  const scopeB = '01000000-0000-4000-8000-000000000002';
  const token = 'a'.repeat(43), tokenB = 'b'.repeat(43);
  const receiver = 'https://mlflow-receiver.example.invalid/fixture';
  const signerUrl = 'https://mlflow-signer.example.invalid/v1/secret/data/fixture/key';
  const signingKey = Buffer.alloc(32,17).toString('base64');
  const fullUpgrade=readFileSync(new URL('./mlflow-fixture-upgrade.sql',import.meta.url),'utf8');
  // The old state records an epoch but not the time. Test both a missing table
  // and the previous version of the table with a NOT NULL timestamp.
  for(const hadTable of [true,false]) {
    if(hadTable) await client.query('ALTER TABLE mlflow_attempt_start ALTER COLUMN started_at SET NOT NULL');
    else await client.query('DROP TABLE mlflow_attempt_start');
    await client.query("DELETE FROM mlflow_upgrade_state WHERE name='attempt-start-v1'");
    await client.query("INSERT INTO mlflow_policy(scope,subscriber,revision,enabled) VALUES ($1,'pre-start',1,true)",[scope]);
    await client.query("INSERT INTO mlflow_delivery(id,scope,subscriber,revision,body,timestamp,epoch,started_epoch,lease_until) VALUES ('pre-start',$1,'pre-start',1,'{}',1,1,1,110)",[scope]);
    await client.query(fullUpgrade); await client.query(fullUpgrade);
    assert.deepEqual((await client.query("SELECT epoch,started_at::int FROM mlflow_attempt_start WHERE delivery_id='pre-start' ORDER BY epoch")).rows,[{epoch:1,started_at:null}]);
    const oldFlight=mlflowStore(client), oldClaim=await oldFlight.claim(scope,'pre-start',110,130);
    await oldFlight.start(scope,'pre-start',oldClaim.epoch,111);
    assert.equal(await oldFlight.settle(scope,'pre-start',oldClaim.epoch,112,'success',null,'success'),true);
    await client.query(fullUpgrade);
    assert.deepEqual((await client.query("SELECT epoch,started_at::int FROM mlflow_attempt_start WHERE delivery_id='pre-start' ORDER BY epoch")).rows,
      [{epoch:1,started_at:null},{epoch:2,started_at:111}]);
    await client.query("DELETE FROM mlflow_attempt_receipt WHERE delivery_id='pre-start'");
    await client.query("DELETE FROM mlflow_attempt_start WHERE delivery_id='pre-start'");
    await client.query("DELETE FROM mlflow_delivery WHERE id='pre-start'");
    await client.query("DELETE FROM mlflow_policy WHERE subscriber='pre-start'");
  }
  // Exercise the actual previous fixture schema, plus a variant with a
  // pre-existing last_result, and ensure the idempotent upgrade preserves it.
  for (const variant of ['pre-retry','unattributed','sparse']) {
    const hadLastResult=variant==='unattributed';
    const legacy='legacy_'+randomUUID().replaceAll('-','');
    await client.query(`CREATE SCHEMA ${legacy}`);
    try {
      await client.query(`SET search_path TO ${legacy}`);
      await client.query(readFileSync(new URL('./mlflow-legacy-schema.sql',import.meta.url),'utf8'));
      if(variant==='sparse') {
        await client.query('DROP TABLE mlflow_replay');
        await client.query('ALTER TABLE mlflow_delivery DROP COLUMN epoch, DROP COLUMN lease_until, DROP COLUMN started_epoch, DROP COLUMN attempts, DROP COLUMN due_at, DROP COLUMN hint_after, DROP COLUMN hint_order, DROP COLUMN dispatch');
        await client.query('DROP SEQUENCE mlflow_hint_order');
      }
      if(hadLastResult) await client.query('ALTER TABLE mlflow_delivery ADD COLUMN last_result text');
      await client.query("INSERT INTO mlflow_policy(scope,subscriber,revision,enabled) VALUES ($1,'legacy',1,true)",[scope]);
      await client.query("INSERT INTO mlflow_delivery(id,scope,subscriber,revision,body,timestamp) VALUES ('legacy',$1,'legacy',1,'{}',1)",[scope]);
      if(hadLastResult) await client.query("UPDATE mlflow_delivery SET last_result='ambiguous' WHERE id='legacy'");
      if(variant!=='sparse') {
        for (const id of ['legacy-pending','legacy-claimed','legacy-started']) {
          await client.query("INSERT INTO mlflow_delivery(id,scope,subscriber,revision,body,timestamp,epoch,lease_until,started_epoch) VALUES ($1,$2,'legacy',1,'{}',1,$3,$4,$5)",[id,scope,id==='legacy-pending'?0:1,id==='legacy-pending'?0:110,id==='legacy-started'?1:0]);
          await client.query("INSERT INTO mlflow_replay(scope,original_id,command,delivery_id,actor) VALUES ($1,'legacy',$2,$2,'old-fixture')",[scope,id]);
        }
      }

      const upgrade=readFileSync(new URL('./mlflow-fixture-upgrade.sql',import.meta.url),'utf8');
      await client.query(upgrade); await client.query(upgrade);
      let legacyRows=await client.query('SELECT * FROM mlflow_legacy_result');
      assert.equal(legacyRows.rows.length,hadLastResult?1:0);
      if(hadLastResult) assert.deepEqual(legacyRows.rows[0],{delivery_id:'legacy',outcome:'pending',result_class:'ambiguous'});
      const oldStore=mlflowStore(client);
      if(variant!=='sparse') {
        assert.equal(await oldStore.claim(scope,'legacy-pending',100,110),null);
        assert.equal(await oldStore.start(scope,'legacy-claimed',1,101),null);
        assert.equal((await oldStore.due(scope,100,100)).some(row=>row.id.startsWith('legacy-')),false);
        assert.equal(await oldStore.settle(scope,'legacy-started',1,102,'success',null,'success'),true);
      }

      const claim=await oldStore.claim(scope,'legacy',100,110);
      await oldStore.start(scope,'legacy',claim.epoch,101);
      assert.equal(await oldStore.settle(scope,'legacy',claim.epoch,102,'success',null,'success'),true);
      assert.equal((await client.query("SELECT count(*)::int n FROM mlflow_attempt_receipt WHERE delivery_id='legacy'")).rows[0].n,1);
      await client.query(upgrade);
      legacyRows=await client.query('SELECT * FROM mlflow_legacy_result');
      assert.equal(legacyRows.rows.length,hadLastResult?1:0);
      if(hadLastResult) assert.equal(legacyRows.rows[0].result_class,'ambiguous');
    } catch(error) {await client.query('ROLLBACK').catch(()=>{});throw error;}
    finally {await client.query(`SET search_path TO ${schema}`);await client.query(`DROP SCHEMA ${legacy} CASCADE`);}
  }
  // Reproduce the earlier fixture schema and test upgrade above its high-water.
  await client.query("ALTER TABLE mlflow_delivery ALTER COLUMN hint_order SET DEFAULT 0");
  await client.query("INSERT INTO mlflow_policy(scope,subscriber,revision,enabled) VALUES ($1,'upgrade',1,true)",[scope]);
  await client.query("INSERT INTO mlflow_delivery(id,scope,subscriber,revision,body,timestamp) VALUES ('old-zero',$1,'upgrade',1,'{}',1)",[scope]);
  await client.query("INSERT INTO mlflow_delivery(id,scope,subscriber,revision,body,timestamp,hint_order) VALUES ('old-high',$1,'upgrade',1,'{}',1,500)",[scope]);
  await client.query(readFileSync(new URL('./mlflow-hint-order-upgrade.sql',import.meta.url),'utf8'));
  await client.query("INSERT INTO mlflow_delivery(id,scope,subscriber,revision,body,timestamp) VALUES ('new-after',$1,'upgrade',1,'{}',1)",[scope]);
  const orders=await client.query("SELECT id,hint_order FROM mlflow_delivery WHERE subscriber='upgrade'");
  const order=Object.fromEntries(orders.rows.map(row=>[row.id,BigInt(row.hint_order)]));
  assert.ok(order['old-zero']>500n && order['new-after']>order['old-zero']);
  await client.query("DELETE FROM mlflow_delivery WHERE subscriber='upgrade'");
  await client.query("DELETE FROM mlflow_policy WHERE subscriber='upgrade'");
  const received = [], hints = [], signerDeny={value:false};
  const env = {ORIGIN:{connectionString:connection.href},SCOPE_A:scope,SCOPE_B:scopeB,
    PRODUCER_TOKEN_A:token,PRODUCER_TOKEN_B:tokenB,MLFLOW_LOCAL_FIXTURE:'1',MLFLOW_SCOPE:scope,
    MLFLOW_RECEIVER_URL:receiver,MLFLOW_SIGNER_URL:signerUrl,MLFLOW_SIGNER_REF:'signing-key',MLFLOW_SIGNER_VERSION:'1',SIGNER_TOKEN:'synthetic',MLFLOW_REPLAY_TOKEN:'c'.repeat(43),
    // Standalone transport fixture: synthetic allow; joined test uses Tenjin.
    TENJIN_PERMIT_TOKEN:'p'.repeat(43),TENJIN_PERMIT:{async fetch(){return new Response(null,{status:204});}},
    HINTS:{async send(message){hints.push(message);}},
    RECEIVER:{async fetch(url,init){ received.push({url,headers:init.headers,body:Buffer.from(init.body)}); const id=init.headers['x-mlflow-delivery-id'], tries=received.filter(r=>r.headers['x-mlflow-delivery-id']===id).length; if(id==='ambiguous' && tries===1) throw Error('receiver effect before response loss'); return new Response(null,id==='throttle' && tries===1?{status:429,headers:{'Retry-After':'18'}}:{status:204}); }},
    SIGNER:{async fetch(){ return signerDeny.value ? new Response(null,{status:404}) : Response.json({data:{metadata:{version:1},data:{key:signingKey}}},{headers:{'cache-control':'no-store'}}); }}};
  await client.query('INSERT INTO mlflow_policy(scope,subscriber,revision,enabled,receiver,signing_key_ref) VALUES ($1,$2,1,true,$3,$4),($1,$5,1,true,$3,NULL)',[scope,'a',receiver,'signing-key','b']);
  const body = Buffer.from('{"entity":"registered_model"}');
  const post = (data, auth=token) => producer.fetch(new Request('https://producer.example.invalid/internal/mlflow/delivery',{
    method:'POST',headers:{authorization:'Bearer '+auth,'content-type':'application/json'},body:JSON.stringify(data)}),env);
  const send = async id => {
    const state={ack:0,retry:0};
    await background.queue({messages:[{body:{mlflowDeliveryId:id},ack(){state.ack++;},retry(){state.retry++;}}]},env);
    return state;
  };
  // A denied permit persists a bounded retry without a receiver effect.
  assert.equal((await post({id:'permit-denied',subscriber:'b',revision:1,timestamp:1,body:body.toString('base64')})).status,200);
  const allowPermit=env.TENJIN_PERMIT;
  env.TENJIN_PERMIT={async fetch(){return new Response(null,{status:403});}};
  assert.deepEqual(await send('permit-denied'),{ack:1,retry:0});
  const denied=(await client.query("SELECT d.attempts,d.outcome,r.result_class,r.retry_delay FROM mlflow_delivery d JOIN mlflow_attempt_receipt r ON r.delivery_id=d.id WHERE d.id='permit-denied'")).rows[0];
  assert.equal(denied.attempts,1); assert.equal(denied.outcome,'pending'); assert.equal(denied.result_class,'permit_unavailable');
  assert.ok(Number(denied.retry_delay)>=1 && Number(denied.retry_delay)<=60); assert.equal(received.length,0);
  await client.query("DELETE FROM mlflow_attempt_receipt WHERE delivery_id='permit-denied'");
  await client.query("DELETE FROM mlflow_attempt_start WHERE delivery_id='permit-denied'");
  await client.query("DELETE FROM mlflow_delivery WHERE id='permit-denied'");
  env.TENJIN_PERMIT=allowPermit;
  for (const [id,subscriber,signingKeyRef] of [['signed','a','signing-key'],['unsigned','b',null]]) {
    const data={id,subscriber,revision:1,timestamp:1,body:body.toString('base64'),signingKeyRef};
    assert.equal((await post(data,tokenB)).status,401);
    assert.equal((await post(data)).status,200);
    assert.equal((await post(data)).status,200);
    assert.equal((await post({...data,body:Buffer.from('{}').toString('base64')})).status,409);
    assert.deepEqual(await send(id),{ack:1,retry:0});
    assert.deepEqual(await send(id),{ack:1,retry:0});
    const seen=received.at(-1);
    assert.equal(seen.url,receiver);
    assert.deepEqual(seen.body,body);
    assert.equal(seen.headers['x-mlflow-delivery-id'],id);
    assert.ok(Number(seen.headers['x-mlflow-timestamp']) > 1);
    if (signingKeyRef) assert.equal(seen.headers['x-mlflow-signature'],'v1,'+createHmac('sha256',signingKey).update(`${id}.${seen.headers['x-mlflow-timestamp']}.`).update(body).digest('base64'));
    else assert.equal(seen.headers['x-mlflow-signature'],undefined);
  }
  assert.equal((await post({id:'bad',subscriber:'a',revision:1,timestamp:1,body:'!!!'})).status,400);
  assert.equal(received.length,2);
  const replay = (data,credential='c'.repeat(43),auth=token) => producer.fetch(new Request('https://producer.example.invalid/internal/mlflow/replay',{
    method:'POST',headers:{authorization:'Bearer '+auth,'x-mlflow-replay-authorization':'Bearer '+credential,'content-type':'application/json'},body:JSON.stringify(data)}),env);
  assert.equal((await replay({id:'signed',command:'one'},'d'.repeat(43))).status,403);
  assert.equal((await replay({id:'signed',command:'one'},'c'.repeat(43),tokenB)).status,401);
  assert.equal((await replay({id:'signed',command:'one'})).status,403);
  await client.query('UPDATE mlflow_policy SET revision=2 WHERE scope=$1 AND subscriber=$2',[scope,'a']);
  assert.equal((await replay({id:'signed',command:'two'})).status,403);
  assert.equal((await client.query('SELECT count(*)::int n FROM mlflow_replay')).rows[0].n,0);
  const throttle={id:'throttle',subscriber:'a',revision:2,timestamp:1,body:body.toString('base64'),signingKeyRef:'signing-key'};
  assert.equal((await post(throttle)).status,200);
  const beforeRetry=Math.floor(Date.now()/1000);
  const originalRandom=Math.random; Math.random=()=>0.5;
  try { assert.deepEqual(await send('throttle'),{ack:1,retry:0}); }
  finally { Math.random=originalRandom; }
  const afterRetry=Math.floor(Date.now()/1000);
  let row=(await client.query("SELECT outcome,due_at,attempts FROM mlflow_delivery WHERE id='throttle'")).rows[0];
  assert.equal(row.outcome,'pending'); assert.equal(row.attempts,1);
  assert.ok(Number(row.due_at)>=beforeRetry+18 && Number(row.due_at)<=afterRetry+18);
  assert.equal(await mlflowStore(client).claim(scope,'throttle',Number(row.due_at)-1,Number(row.due_at)+30),null);
  await background.scheduled({},env); assert.equal(hints.some(h=>h.mlflowDeliveryId==='throttle'),false);
  await client.query("UPDATE mlflow_delivery SET due_at=0 WHERE id='throttle'");
  const savedHints=env.HINTS;
  env.HINTS={async send(){throw Error('injected broker outage');}};
  await background.scheduled({},env);
  assert.equal((await client.query("SELECT outcome FROM mlflow_delivery WHERE id='throttle'")).rows[0].outcome,'pending');
  env.HINTS=savedHints;
  await background.scheduled({},env); assert.equal(hints.filter(h=>h.mlflowDeliveryId==='throttle').length,1);
  assert.deepEqual(await send('throttle'),{ack:1,retry:0});
  assert.equal((await client.query("SELECT outcome FROM mlflow_delivery WHERE id='throttle'")).rows[0].outcome,'success');
  const ambiguous={id:'ambiguous',subscriber:'a',revision:2,timestamp:1,body:body.toString('base64'),signingKeyRef:'signing-key'};
  assert.equal((await post(ambiguous)).status,200);
  const ambiguousBefore=Math.floor(Date.now()/1000), savedRandom=Math.random; Math.random=()=>0.5;
  try {assert.deepEqual(await send('ambiguous'),{ack:1,retry:0});} finally {Math.random=savedRandom;}
  const ambiguousAfter=Math.floor(Date.now()/1000);
  row=(await client.query("SELECT outcome,last_result,due_at FROM mlflow_delivery WHERE id='ambiguous'")).rows[0];
  assert.equal(row.outcome,'pending'); assert.equal(row.last_result,'ambiguous');
  assert.ok(Number(row.due_at)>=ambiguousBefore+3 && Number(row.due_at)<=ambiguousAfter+3);
  assert.deepEqual(await send('ambiguous'),{ack:0,retry:1});
  assert.equal(received.filter(r=>r.headers['x-mlflow-delivery-id']==='ambiguous').length,1);
  await client.query("UPDATE mlflow_delivery SET due_at=0 WHERE id='ambiguous'");
  assert.deepEqual(await send('ambiguous'),{ack:1,retry:0});
  assert.equal(received.filter(r=>r.headers['x-mlflow-delivery-id']==='ambiguous').length,2);
  row=(await client.query("SELECT outcome,last_result FROM mlflow_delivery WHERE id='ambiguous'")).rows[0];
  assert.deepEqual(row,{outcome:'success',last_result:'success'});
  let history=await client.query("SELECT epoch,outcome,result_class,retry_delay::int FROM mlflow_attempt_receipt WHERE delivery_id='ambiguous' ORDER BY epoch");
  assert.deepEqual(history.rows,[{epoch:1,outcome:'pending',result_class:'ambiguous',retry_delay:3},
    {epoch:2,outcome:'success',result_class:'success',retry_delay:null}]);
  assert.equal((await replay({id:'ambiguous',command:'preserve-history'})).status,403);
  history=await client.query("SELECT epoch,outcome,result_class,retry_delay::int FROM mlflow_attempt_receipt WHERE delivery_id='ambiguous' ORDER BY epoch");
  assert.deepEqual(history.rows,[{epoch:1,outcome:'pending',result_class:'ambiguous',retry_delay:3},
    {epoch:2,outcome:'success',result_class:'success',retry_delay:null}]);
  // A conflicting receipt makes the entire settlement fail atomically.
  const atomic=mlflowStore(client);
  await atomic.admit(scope,{id:'atomic',subscriber:'a',revision:2,body,timestamp:1,signingKeyRef:'signing-key'});
  const atomicClaim=await atomic.claim(scope,'atomic',100,110);
  await atomic.start(scope,'atomic',atomicClaim.epoch,101);
  await client.query("INSERT INTO mlflow_attempt_receipt(delivery_id,epoch,outcome,result_class,recorded_at) VALUES ('atomic',$1,'pending','injected',101)",[atomicClaim.epoch]);
  await assert.rejects(()=>atomic.settle(scope,'atomic',atomicClaim.epoch,102,'success',null,'success'));
  assert.equal((await client.query("SELECT outcome FROM mlflow_delivery WHERE id='atomic'")).rows[0].outcome,'pending');
  await client.query("DELETE FROM mlflow_attempt_receipt WHERE delivery_id='atomic'");
  assert.equal(await atomic.settle(scope,'atomic',atomicClaim.epoch,102,'success',null,'success'),true);
  // The start record and claim transition must commit together.
  await atomic.admit(scope,{id:'atomic-start',subscriber:'a',revision:2,body,timestamp:1,signingKeyRef:'signing-key'});
  const atomicStartClaim=await atomic.claim(scope,'atomic-start',100,110);
  await client.query("INSERT INTO mlflow_attempt_start VALUES ('atomic-start',$1,101)",[atomicStartClaim.epoch]);
  await assert.rejects(()=>atomic.start(scope,'atomic-start',atomicStartClaim.epoch,101));
  assert.deepEqual((await client.query("SELECT started_epoch,attempts FROM mlflow_delivery WHERE id='atomic-start'")).rows[0],{started_epoch:0,attempts:0});
  await client.query("DELETE FROM mlflow_attempt_start WHERE delivery_id='atomic-start'");
  await atomic.start(scope,'atomic-start',atomicStartClaim.epoch,101);
  assert.equal(await atomic.settle(scope,'atomic-start',atomicStartClaim.epoch,102,'success',null,'success'),true);
  // Receiver sees an effect, then the worker dies before persisting outcome.
  const crash={id:'crash-effect',subscriber:'a',revision:2,body,timestamp:1,signingKeyRef:'signing-key'};
  await atomic.admit(scope,crash);
  const crashed=await atomic.claim(scope,crash.id,100,110);
  const interrupted={...atomic,async settle(){throw Error('injected crash before settlement');}};
  await assert.rejects(()=>dispatchMlflow({store:interrupted,attempt:crashed,env,clock:()=>101000,random:()=>0}),/injected crash/);
  assert.equal(received.filter(r=>r.headers['x-mlflow-delivery-id']===crash.id).length,1);
  assert.deepEqual((await client.query("SELECT epoch,started_at::int FROM mlflow_attempt_start WHERE delivery_id='crash-effect' ORDER BY epoch")).rows,[{epoch:1,started_at:101}]);
  assert.equal((await client.query("SELECT count(*)::int n FROM mlflow_attempt_receipt WHERE delivery_id='crash-effect'")).rows[0].n,0);
  assert.equal(await atomic.claim(scope,crash.id,109,130),null);
  const takeover=await atomic.claim(scope,crash.id,110,130);
  assert.equal(await atomic.settle(scope,crash.id,crashed.epoch,111,'success',null,'success'),false);
  assert.deepEqual(await dispatchMlflow({store:atomic,attempt:takeover,env,clock:()=>111000,random:()=>0}),{outcome:'success',settled:true,status:204});
  assert.equal(received.filter(r=>r.headers['x-mlflow-delivery-id']===crash.id).length,2);
  assert.deepEqual((await client.query("SELECT s.epoch,s.started_at::int,r.result_class FROM mlflow_attempt_start s LEFT JOIN mlflow_attempt_receipt r USING(delivery_id,epoch) WHERE s.delivery_id='crash-effect' ORDER BY s.epoch")).rows,
    [{epoch:1,started_at:101,result_class:null},{epoch:2,started_at:111,result_class:'success'}]);
  const store=mlflowStore(client), dead={id:'dlq',subscriber:'a',revision:2,body,timestamp:1,signingKeyRef:'signing-key'};
  await store.admit(scope,dead);
  const first=await store.claim(scope,'dlq',100,110); await store.start(scope,'dlq',first.epoch,101);
  assert.equal(await store.settle(scope,'dlq',first.epoch,102,'pending'),true);
  assert.equal(await store.deadLetter(scope,'dlq',first.epoch,103),false);
  assert.equal(await store.claim(scope,'dlq',103,110),null);
  const fresh=await store.claim(scope,'dlq',104,110); await store.start(scope,'dlq',fresh.epoch,105);
  assert.equal(await store.deadLetter(scope,'dlq',first.epoch,106),false);
  assert.equal(await store.settle(scope,'dlq',fresh.epoch,106,'success'),true);
  assert.equal(await store.deadLetter(scope,'dlq',fresh.epoch,107),false);
  const exhausted={id:'exhausted',subscriber:'a',revision:2,body,timestamp:1,signingKeyRef:'signing-key',sendBudget:1};
  await store.admit(scope,exhausted);
  const last=await store.claim(scope,'exhausted',200,220); const lastStart=await store.start(scope,'exhausted',last.epoch,201);
  assert.equal(await store.deadLetter(scope,'exhausted',last.epoch,202),false);
  assert.equal(await store.authorizeSend(scope,lastStart,202),true);
  assert.equal(await store.deadLetter(scope,'exhausted',last.epoch,203),false);
  assert.equal(await store.deadLetter(scope,'exhausted',last.epoch,221),true);
  assert.equal(await store.settle(scope,'exhausted',last.epoch,222,'success'),false);
  await store.markDispatched(scope,'exhausted');
  assert.equal((await store.get(scope,'exhausted')).outcome,'exhausted');
  const disabled={id:'disabled',subscriber:'b',revision:1,timestamp:1,body:body.toString('base64')};
  assert.equal((await post(disabled)).status,200);
  await client.query('UPDATE mlflow_policy SET enabled=false WHERE scope=$1 AND subscriber=$2',[scope,'b']);
  assert.equal((await replay({id:'unsigned',command:'after-disabled'})).status,403);
  assert.deepEqual(await send('disabled'),{ack:0,retry:1});
  assert.equal(received.filter(r=>r.headers['x-mlflow-delivery-id']==='disabled').length,0);
  await client.query("UPDATE mlflow_delivery SET outcome='failed' WHERE outcome='pending'");
  for(let i=0;i<5;i++) {
    const sub=i===4?'z':'held'+i, key=i===4?null:'signing-key';
    await client.query('INSERT INTO mlflow_policy(scope,subscriber,revision,enabled,receiver,signing_key_ref) VALUES ($1,$2,1,true,$3,$4)',[scope,sub,receiver,key]);
    assert.equal((await post({id:sub,subscriber:sub,revision:1,timestamp:1,body:body.toString('base64'),signingKeyRef:key})).status,200);
  }
  hints.length=0; signerDeny.value=true;
  const originalClock=Date.now;
  let fixtureNow=Math.floor(originalClock()/1000);
  Date.now=()=>fixtureNow*1000;
  try {
    await background.scheduled({},env);
    assert.deepEqual(hints.map(h=>h.mlflowDeliveryId).sort(),['held0','held1','held2','held3']);
    for(const hint of [...hints]) assert.deepEqual(await send(hint.mlflowDeliveryId),{ack:0,retry:1});
    hints.length=0;
    // Both the lease and hint reservation expire before the next real cron.
    fixtureNow+=61;
    await background.scheduled({},env);
    assert.ok(hints.some(h=>h.mlflowDeliveryId==='z'));
    assert.deepEqual(await send('z'),{ack:1,retry:0});
    assert.equal((await client.query("SELECT outcome FROM mlflow_delivery WHERE id='z'")).rows[0].outcome,'success');

    // Failed queue writes must also advance rotation, not monopolize the page.
    await client.query("UPDATE mlflow_delivery SET outcome='failed' WHERE outcome='pending'");
    for(let i=0;i<5;i++) {
      const sub=i===4?'fz':'fh'+i;
      await client.query('INSERT INTO mlflow_policy(scope,subscriber,revision,enabled,receiver,signing_key_ref) VALUES ($1,$2,1,true,$3,NULL)',[scope,sub,receiver]);
      assert.equal((await post({id:sub,subscriber:sub,revision:1,timestamp:1,body:body.toString('base64')})).status,200);
    }
    const healthyHints=env.HINTS;
    let failures=0;
    env.HINTS={async send(){failures++;throw Error('injected queue outage');}};
    await background.scheduled({},env);
    assert.equal(failures,4);
    env.HINTS=healthyHints; hints.length=0;
    fixtureNow+=61;
    await background.scheduled({},env);
    assert.ok(hints.some(h=>h.mlflowDeliveryId==='fz'));
    assert.deepEqual(await send('fz'),{ack:1,retry:0});

    // Continuous arrivals must enter the same rotation as existing work.
    await client.query("UPDATE mlflow_delivery SET outcome='failed' WHERE outcome='pending'");
    for(let i=0;i<4;i++) {
      const sub='old'+i;
      await client.query('INSERT INTO mlflow_policy(scope,subscriber,revision,enabled,receiver,signing_key_ref) VALUES ($1,$2,1,true,$3,$4)',[scope,sub,receiver,'signing-key']);
      assert.equal((await post({id:sub,subscriber:sub,revision:1,timestamp:1,body:body.toString('base64'),signingKeyRef:'signing-key'})).status,200);
    }
    const visits=new Map([['old0',0],['old1',0],['old2',0],['old3',0]]);
    let freshDelivered=0;
    const scanAndProcess=async()=>{
      hints.length=0;
      await background.scheduled({},env);
      for(const hint of [...hints]) {
        const id=hint.mlflowDeliveryId;
        if(visits.has(id)) {visits.set(id,visits.get(id)+1);assert.deepEqual(await send(id),{ack:0,retry:1});}
        else {assert.deepEqual(await send(id),{ack:1,retry:0});freshDelivered++;}
      }
    };
    await scanAndProcess();
    for(let cycle=0;cycle<3;cycle++) {
      const previous=await client.query("SELECT max(hint_order) value FROM mlflow_delivery WHERE id LIKE 'old%'");
      for(let i=0;i<4;i++) {
        const sub=`fresh${cycle}_${i}`;
        await client.query('INSERT INTO mlflow_policy(scope,subscriber,revision,enabled,receiver,signing_key_ref) VALUES ($1,$2,1,true,$3,NULL)',[scope,sub,receiver]);
        assert.equal((await post({id:sub,subscriber:sub,revision:1,timestamp:1,body:body.toString('base64')})).status,200);
      }
      const admitted=await client.query('SELECT min(hint_order) value FROM mlflow_delivery WHERE id LIKE $1',[`fresh${cycle}_%`]);
      assert.ok(BigInt(admitted.rows[0].value)>BigInt(previous.rows[0].value));
      fixtureNow+=61;
      await scanAndProcess();
    }
    for(const count of visits.values()) assert.ok(count>=2,'old held delivery was not revisited');
    assert.ok(freshDelivered>0,'new healthy deliveries were not selected');
    const orderCounts=await client.query('SELECT count(*)::int total,count(DISTINCT hint_order)::int unique_total FROM mlflow_delivery');
    assert.equal(orderCounts.rows[0].total,orderCounts.rows[0].unique_total);
  } finally { Date.now=originalClock; }
  assert.equal((await producer.fetch(new Request('https://producer.example.invalid/internal/mlflow/delivery',{method:'POST'}),{...env,MLFLOW_LOCAL_FIXTURE:'0'})).status,404);
  console.log('PASS actual producer and background entrypoints with PostgreSQL, scoped admission and signed/unsigned service bindings');
} finally {
  try { await control.query('ROLLBACK').catch(()=>{}); await control.end().catch(()=>{}); if (created) await client.query(`DROP SCHEMA ${schema} CASCADE`); }
  finally { await client.end().catch(()=>{}); }
}
