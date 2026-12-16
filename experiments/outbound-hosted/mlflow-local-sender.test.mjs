import {test} from 'node:test';
import assert from 'node:assert/strict';
import {sendLocal} from './mlflow-local-sender.mjs';

test('disabled or missing signing key holds without sending', async () => {
  const base = {scope:'fixture',attempt:{id:'delivery',epoch:1,signing_key_ref:'key'},
    receiver:'http://127.0.0.1:1234/receiver',allowedReceiver:'http://127.0.0.1:1234/receiver',now:()=>100};
  let starts = 0;
  const store = {async start(){ starts++; return null; }};
  assert.deepEqual(await sendLocal({...base,store,keys:new Map()}),{outcome:'held'});
  assert.equal(starts,0);
  assert.deepEqual(await sendLocal({...base,store,keys:new Map([['key','fixture-secret']])}),{outcome:'held'});
  assert.equal(starts,1);
  await assert.rejects(()=>sendLocal({...base,store,receiver:'https://example.com/',allowedReceiver:'https://example.com/',keys:new Map()}),/loopback/);
});
