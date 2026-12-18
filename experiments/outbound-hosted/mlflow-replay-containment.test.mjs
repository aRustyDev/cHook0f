import {test} from 'node:test';
import assert from 'node:assert/strict';
import {mlflowStore} from './mlflow-store.mjs';

test('guarded replay activation fails closed without touching the ledger', async () => {
  const store = mlflowStore({query() { throw Error('unexpected ledger access'); }});
  assert.equal(await store.activateReplay('scope', 'event', 'command'), null);
  await assert.rejects(() => store.activateReplay('scope', '../bad', 'command'), TypeError);
});

test('legacy replay is denied before a database can create a dispatchable delivery', async () => {
  const store=mlflowStore({query(){throw Error('unexpected ledger access')}});
  assert.equal(await store.replay('scope','event','command'),null);
  const {default:producer}=await import('./producer.mjs');
  const scope='01000000-0000-4000-8000-000000000001';
  const env={MLFLOW_LOCAL_FIXTURE:'1',MLFLOW_SCOPE:scope,SCOPE_A:scope,SCOPE_B:'01000000-0000-4000-8000-000000000002',PRODUCER_TOKEN_A:'a'.repeat(43),PRODUCER_TOKEN_B:'b'.repeat(43),MLFLOW_REPLAY_TOKEN:'c'.repeat(43)};
  const response=await producer.fetch(new Request('https://producer.example.invalid/internal/mlflow/replay',{method:'POST',headers:{authorization:'Bearer '+env.PRODUCER_TOKEN_A,'x-mlflow-replay-authorization':'Bearer '+env.MLFLOW_REPLAY_TOKEN,'content-type':'application/json'},body:JSON.stringify({id:'event',command:'command'})}),env);
  assert.equal(response.status,403);
});
