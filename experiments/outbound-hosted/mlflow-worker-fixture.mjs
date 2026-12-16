// Exercises the actual producer and background module entrypoints locally.
import assert from 'node:assert/strict';
import {randomUUID,createHmac} from 'node:crypto';
import {readFileSync} from 'node:fs';
import pg from 'pg';
import producer from './producer.mjs';
import background from './background.mjs';

if (process.env.TENJIN_R2_LIVE !== '0' || !process.env.LOCAL_POSTGRES_URL) throw Error('local fixture settings required');
const target = new URL(process.env.LOCAL_POSTGRES_URL);
if (target.protocol !== 'postgresql:' || target.hostname !== '127.0.0.1' || target.pathname !== '/fixture') throw Error('disposable loopback database required');
const schema = 'fixture_' + randomUUID().replaceAll('-','');
const client = new pg.Client({connectionString:process.env.LOCAL_POSTGRES_URL});
const connection = new URL(process.env.LOCAL_POSTGRES_URL);
connection.searchParams.set('options',`-c search_path=${schema}`);
let created = false;
try {
  await client.connect();
  await client.query(`CREATE SCHEMA ${schema}`); created = true;
  await client.query(`SET search_path TO ${schema}`);
  await client.query(readFileSync(new URL('./mlflow-store.sql',import.meta.url),'utf8'));
  const scope = '01000000-0000-4000-8000-000000000001';
  const scopeB = '01000000-0000-4000-8000-000000000002';
  const token = 'a'.repeat(43), tokenB = 'b'.repeat(43);
  const receiver = 'https://mlflow-receiver.example.invalid/fixture';
  const signerUrl = 'https://mlflow-signer.example.invalid/v1/secret/data/fixture/key';
  const signingKey = Buffer.alloc(32,17).toString('base64');
  const received = [];
  const env = {ORIGIN:{connectionString:connection.href},SCOPE_A:scope,SCOPE_B:scopeB,
    PRODUCER_TOKEN_A:token,PRODUCER_TOKEN_B:tokenB,MLFLOW_LOCAL_FIXTURE:'1',MLFLOW_SCOPE:scope,
    MLFLOW_RECEIVER_URL:receiver,MLFLOW_SIGNER_URL:signerUrl,MLFLOW_SIGNER_REF:'signing-key',MLFLOW_SIGNER_VERSION:'1',SIGNER_TOKEN:'synthetic',
    RECEIVER:{async fetch(url,init){ received.push({url,headers:init.headers,body:Buffer.from(init.body)}); return new Response(null,{status:204}); }},
    SIGNER:{async fetch(){ return Response.json({data:{metadata:{version:1},data:{key:signingKey}}},{headers:{'cache-control':'no-store'}}); }}};
  await client.query('INSERT INTO mlflow_policy(scope,subscriber,revision,enabled,receiver,signing_key_ref) VALUES ($1,$2,1,true,$3,$4),($1,$5,1,true,$3,NULL)',[scope,'a',receiver,'signing-key','b']);
  const body = Buffer.from('{"entity":"registered_model"}');
  const post = (data, auth=token) => producer.fetch(new Request('https://producer.example.invalid/internal/mlflow/delivery',{
    method:'POST',headers:{authorization:'Bearer '+auth,'content-type':'application/json'},body:JSON.stringify(data)}),env);
  const send = async id => {
    const state={ack:0,retry:0};
    await background.queue({messages:[{body:{mlflowDeliveryId:id},ack(){state.ack++;},retry(){state.retry++;}}]},env);
    return state;
  };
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
  const disabled={id:'disabled',subscriber:'b',revision:1,timestamp:1,body:body.toString('base64')};
  assert.equal((await post(disabled)).status,200);
  await client.query('UPDATE mlflow_policy SET enabled=false WHERE scope=$1 AND subscriber=$2',[scope,'b']);
  assert.deepEqual(await send('disabled'),{ack:0,retry:1});
  assert.equal(received.length,2);
  assert.equal((await producer.fetch(new Request('https://producer.example.invalid/internal/mlflow/delivery',{method:'POST'}),{...env,MLFLOW_LOCAL_FIXTURE:'0'})).status,404);
  console.log('PASS actual producer and background entrypoints with PostgreSQL, scoped admission and signed/unsigned service bindings');
} finally {
  try { if (created) await client.query(`DROP SCHEMA ${schema} CASCADE`); }
  finally { await client.end().catch(()=>{}); }
}
