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
  const store={async start(){return {...attempt,attempts:1,body:Buffer.from('{}'),policy_receiver:receiver,policy_key_ref:null};},
    async settle(...args){settlement=args;return true;}};
  const env={MLFLOW_SCOPE:'scope',MLFLOW_RECEIVER_URL:receiver,
    RECEIVER:{async fetch(){return new Response(null,{status:429,headers:{'Retry-After':'12'}});}}};
  assert.deepEqual(await dispatchMlflow({store,attempt,env,clock:()=>now*1000,random:()=>0.5}),{outcome:'pending',settled:true,status:429});
  assert.deepEqual(settlement,['scope','fixture',3,now,'pending',12,'retryable_http']);
});
test('a lost response persists an ambiguous fenced retry with the same delivery identity',async()=>{
  const receiver='https://mlflow-receiver.example.invalid/fixture';
  const attempt={id:'fixture',epoch:3,signing_key_ref:null};
  let settlement;
  const store={async start(){return {...attempt,attempts:1,body:Buffer.from('{}'),policy_receiver:receiver,policy_key_ref:null};},
    async settle(...args){settlement=args;return true;}};
  const env={MLFLOW_SCOPE:'scope',MLFLOW_RECEIVER_URL:receiver,RECEIVER:{async fetch(){throw Error('response lost');}}};
  assert.deepEqual(await dispatchMlflow({store,attempt,env,clock:()=>now*1000,random:()=>0.5}),{outcome:'pending',settled:true,ambiguous:true});
  assert.deepEqual(settlement,['scope','fixture',3,now,'pending',3,'ambiguous']);
});
