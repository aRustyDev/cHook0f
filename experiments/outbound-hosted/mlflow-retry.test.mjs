import {test} from 'node:test';
import assert from 'node:assert/strict';
import {retryDelay} from './mlflow-retry.mjs';
import {dispatchMlflow} from './mlflow-dispatch.mjs';

const now = 1700000000;
const input = {attempts:1,status:429,now,random:()=>0.5};
test('bounded exponential retry honors valid delay seconds and HTTP dates',()=>{
  assert.equal(retryDelay({...input,retryAfter:null}),3);
  assert.equal(retryDelay({...input,retryAfter:'12'}),12);
  assert.equal(retryDelay({...input,retryAfter:'9999999999'}),60);
  assert.equal(retryDelay({...input,retryAfter:'999999999999999999999'}),60);
  assert.equal(retryDelay({...input,retryAfter:'000000000000000000000'}),3);
  assert.equal(retryDelay({...input,retryAfter:new Date((now+40)*1000).toUTCString()}),40);
  assert.equal(retryDelay({...input,retryAfter:new Date((now+500)*1000).toUTCString()}),60);
  assert.equal(retryDelay({...input,retryAfter:new Date((now-10)*1000).toUTCString()}),3);
  assert.equal(retryDelay({...input,status:502,retryAfter:'21'}),21);
  assert.equal(retryDelay({...input,attempts:100,random:()=>0.999,retryAfter:null}),48);
  assert.equal(retryDelay({...input,random:()=>0,retryAfter:'0'}),2);
  assert.equal(retryDelay({...input,random:()=>0.999,retryAfter:'1'}),3);
});
test('malformed and inapplicable Retry-After values never escape bounds',()=>{
  for(const value of ['-1','1.5','tomorrow','Wed, 31 Feb 2027 00:00:00 GMT',''])
    assert.equal(retryDelay({...input,retryAfter:value}),3);
  assert.equal(retryDelay({...input,status:400,retryAfter:'50'}),3);
  assert.throws(()=>retryDelay({...input,random:()=>1}),/invalid random/);
});
test('the Worker sender persists the chosen delay with the current fenced attempt',async()=>{
  const receiver='https://mlflow-receiver.example.invalid/fixture';
  const attempt={id:'fixture',epoch:3,signing_key_ref:null};
  let settlement;
  const store={async currentStart(){return true;},async authorizeSend(){return true;},async start(){return {...attempt,lease_until:now+30,attempts:1,authorized_sends:0,send_limit:24,body:Buffer.from('{}'),policy_receiver:receiver,policy_key_ref:null};},
    async settle(...args){settlement=args;return true;}};
  const env={TENJIN_PERMIT_TOKEN:'p'.repeat(43),TENJIN_PERMIT:{async fetch(){return new Response(null,{status:204});}},MLFLOW_SCOPE:'scope',MLFLOW_RECEIVER_URL:receiver,
    RECEIVER:{async fetch(){return new Response(null,{status:429,headers:{'Retry-After':'12'}});}}};
  assert.deepEqual(await dispatchMlflow({store,attempt,env,clock:()=>now*1000,random:()=>0.5}),{outcome:'pending',settled:true,status:429});
  assert.deepEqual(settlement,['scope','fixture',3,now,'pending',12,'retryable_http']);
});
test('a lost response persists an ambiguous fenced retry with the same delivery identity',async()=>{
  const receiver='https://mlflow-receiver.example.invalid/fixture';
  const attempt={id:'fixture',epoch:3,signing_key_ref:null};
  let settlement;
  const store={async currentStart(){return true;},async authorizeSend(){return true;},async start(){return {...attempt,lease_until:now+30,attempts:1,authorized_sends:0,send_limit:24,body:Buffer.from('{}'),policy_receiver:receiver,policy_key_ref:null};},
    async settle(...args){settlement=args;return true;}};
  const env={TENJIN_PERMIT_TOKEN:'p'.repeat(43),TENJIN_PERMIT:{async fetch(){return new Response(null,{status:204});}},MLFLOW_SCOPE:'scope',MLFLOW_RECEIVER_URL:receiver,RECEIVER:{async fetch(){throw Error('response lost');}}};
  assert.deepEqual(await dispatchMlflow({store,attempt,env,clock:()=>now*1000,random:()=>0.5}),{outcome:'pending',settled:true,ambiguous:true});
  assert.deepEqual(settlement,['scope','fixture',3,now,'pending',3,'ambiguous']);
});
test('private permit and live fence are required before every synthetic send',async()=>{
  const receiver='https://mlflow-receiver.example.invalid/fixture';
  const attempt={id:'fixture',epoch:3,signing_key_ref:null};
  for (const mode of ['missing','denied','unavailable','stale-before','stale-after','short-lease','wrong-status']) {
    let checks=0,sends=0,requests=0,reservations=0;
    const store={async start(){return {...attempt,lease_until:now+(mode==='short-lease'?3:30),attempts:1,authorized_sends:0,send_limit:24,body:Buffer.from('{}'),policy_receiver:receiver,policy_key_ref:null};},
      async currentStart(){checks++; return mode!=='stale-before';},
      async authorizeSend(){reservations++; assert.equal(checks,1); return mode!=='stale-after';},
      async settle(scope,id,epoch,time,outcome,delay,result){assert.deepEqual([scope,id,epoch,time,outcome,result],['scope','fixture',3,now,'pending','permit_unavailable']); assert.ok(delay>=1 && delay<=60);return true;}};
    const env={TENJIN_PERMIT_TOKEN:'p'.repeat(43),MLFLOW_SCOPE:'scope',MLFLOW_RECEIVER_URL:receiver,RECEIVER:{async fetch(){sends++;return new Response(null,{status:204});}}};
    if (mode!=='missing') env.TENJIN_PERMIT={async fetch(url,options){requests++; assert.equal(url,'https://tenjin-permit.example.invalid/start'); assert.deepEqual(JSON.parse(options.body),{scope:'scope',id:'fixture',epoch:3}); if(mode==='unavailable') throw Error('outage'); return new Response(null,{status:mode==='denied'?403:mode==='wrong-status'?200:204});}};
    const reachedReservation=mode==='stale-after' || mode==='short-lease';
    assert.deepEqual(await dispatchMlflow({store,attempt,env,clock:()=>now*1000}),mode==='stale-before' || reachedReservation ? {outcome:'held'}:{outcome:'pending',settled:true,permitUnavailable:true},mode);
    assert.equal(reservations,reachedReservation?1:0,mode);
    assert.equal(sends,0,mode);
    if(mode==='stale-before') assert.equal(requests,0);
  }
});

test('permit denial and outage never repeat an ambiguous settlement',async()=>{
  const receiver='https://mlflow-receiver.example.invalid/fixture';
  const attempt={id:'fixture',epoch:3,signing_key_ref:null};
  for (const mode of ['denied','unavailable']) {
    let settlements=0,sends=0,committed=false;
    const error=new Error('settlement response lost after commit');
    const store={async start(){return {...attempt,attempts:1,authorized_sends:0,send_limit:24,body:Buffer.from('{}'),policy_receiver:receiver,policy_key_ref:null};},
      async currentStart(){return true;},
      async settle(){settlements++;committed=true;throw error;}};
    const env={TENJIN_PERMIT_TOKEN:'p'.repeat(43),MLFLOW_SCOPE:'scope',MLFLOW_RECEIVER_URL:receiver,
      TENJIN_PERMIT:{async fetch(){if(mode==='unavailable')throw Error('outage');return new Response(null,{status:403});}},
      RECEIVER:{async fetch(){sends++;return new Response(null,{status:204});}}};
    await assert.rejects(dispatchMlflow({store,attempt,env,clock:()=>now*1000}),err=>err===error);
    assert.equal(committed,true); assert.equal(settlements,1); assert.equal(sends,0);
  }
});

test('signed and unsigned synthetic deliveries preserve MLflow wire bytes; an unreadable key suppresses sending',async()=>{
  const {createHmac} = await import('node:crypto');
  const receiver='https://mlflow-receiver.example.invalid/fixture';
  const body=Buffer.from('{"entity": "registered_model", "data": {"name": "fixture"}}');
  const key=Buffer.alloc(32,7).toString('base64');
  for (const mode of ['signed','unsigned','unreadable']) {
    const attempt={id:'fixture-'+mode,epoch:1,signing_key_ref:mode==='unsigned'?null:'fixture-key'};
    let sends=0,starts=0,permits=0,settlements=0;
    const store={async start(){starts++;return {...attempt,lease_until:now+30,attempts:1,body,policy_receiver:receiver,policy_key_ref:attempt.signing_key_ref};},
      async currentStart(){return true;}, async authorizeSend(){return true;}, async settle(){settlements++;return true;}};
    const env={MLFLOW_SCOPE:'scope',MLFLOW_RECEIVER_URL:receiver,MLFLOW_SIGNER_URL:'https://mlflow-signer.example.invalid/v1/secret/data/fixture',
      MLFLOW_SIGNER_REF:'fixture-key',MLFLOW_SIGNER_VERSION:'1',SIGNER_TOKEN:'synthetic',TENJIN_PERMIT_TOKEN:'p'.repeat(43),
      SIGNER:{async fetch(){return mode==='unreadable'?new Response(null,{status:403}):Response.json({data:{data:{key},metadata:{version:1}}},{headers:{'cache-control':'no-store'}});}},
      TENJIN_PERMIT:{async fetch(){permits++;return new Response(null,{status:204});}},
      RECEIVER:{async fetch(url,init){sends++;assert.equal(url,receiver);assert.deepEqual(Buffer.from(init.body),body);assert.equal(init.redirect,'manual');
        assert.equal(init.headers['content-type'],'application/json');assert.equal(init.headers['x-mlflow-delivery-id'],attempt.id);
        assert.equal(init.headers['x-mlflow-timestamp'],String(now));
        const expected='v1,'+createHmac('sha256',key).update(`${attempt.id}.${now}.`).update(body).digest('base64');
        assert.equal(init.headers['x-mlflow-signature'],mode==='signed'?expected:undefined);
        return new Response(null,{status:204});}}};
    const result=await dispatchMlflow({store,attempt,env,clock:()=>now*1000});
    assert.equal(result.outcome,mode==='unreadable'?'held':'success');
    assert.equal(sends,mode==='unreadable'?0:1);assert.equal(starts,mode==='unreadable'?0:1);
    assert.equal(permits,mode==='unreadable'?0:1);assert.equal(settlements,mode==='unreadable'?0:1);
  }
});
