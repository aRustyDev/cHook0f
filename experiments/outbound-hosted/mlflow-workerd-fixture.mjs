import assert from 'node:assert/strict';
import {randomUUID} from 'node:crypto';
import {readFileSync} from 'node:fs';
import {setTimeout as delay} from 'node:timers/promises';
import {Miniflare,convertV4MiniflareOptions} from 'miniflare';
import pg from 'pg';
import {compatibilityDate,compatibilityFlags} from './config.mjs';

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
try {
  await admin.connect(); await admin.query(`CREATE DATABASE ${database}`); created=true;
  await client.connect();
  await client.query(readFileSync(new URL('./mlflow-store.sql',import.meta.url),'utf8'));
  const scope='01000000-0000-4000-8000-000000000001', scopeB='01000000-0000-4000-8000-000000000002';
  const token='a'.repeat(43), tokenB='b'.repeat(43), receiver='https://mlflow-receiver.example.invalid/fixture';
  await client.query('INSERT INTO mlflow_policy(scope,subscriber,revision,enabled,receiver,signing_key_ref) VALUES ($1,$2,1,true,$3,NULL)',[scope,'b',receiver]);
  const received=[], acknowledgements=[];
  const worker = name => ({name,modules:true,script:readFileSync(process.env.MLFLOW_BUILD_DIR+'/'+name+'.js','utf8'),compatibilityDate,compatibilityFlags,
    hyperdrives:{ORIGIN:target.href}});
  mf = new Miniflare(convertV4MiniflareOptions({workers:[
    {...worker('producer'),bindings:{SCOPE_A:scope,SCOPE_B:scopeB,PRODUCER_TOKEN_A:token,PRODUCER_TOKEN_B:tokenB,MLFLOW_LOCAL_FIXTURE:'1',MLFLOW_SCOPE:scope}},
    {...worker('background'),bindings:{MLFLOW_LOCAL_FIXTURE:'1',MLFLOW_SCOPE:scope,TENJIN_PERMIT_TOKEN:'p'.repeat(43),MLFLOW_RECEIVER_URL:receiver},
      queueProducers:{HINTS:'fixture-hints'},queueConsumers:{'fixture-hints':{maxBatchSize:1,maxBatchTimeout:1,maxRetries:1}},
      serviceBindings:{async TENJIN_PERMIT(){return new Response(null,{status:204});},async RECEIVER(request){received.push({body:await request.text(),id:request.headers.get('x-mlflow-delivery-id')});return new Response(null,{status:204});},
        async MLFLOW_ACK_RECEIPT(request){acknowledgements.push(await request.json());return new Response(null,{status:204});}}},
  ]}));
  const producer=await mf.getWorker('producer');
  const response=await producer.fetch('https://producer.example.invalid/internal/mlflow/delivery',{
    method:'POST',headers:{authorization:'Bearer '+token,'content-type':'application/json'},
    body:JSON.stringify({id:'workerd-delivery',subscriber:'b',revision:1,timestamp:1,body:Buffer.from('{}').toString('base64')})});
  assert.equal(response.status,200);
  const queue=await mf.getQueueProducer('HINTS','background');
  await queue.send({mlflowDeliveryId:'workerd-delivery'});
  let row;
  for(let i=0;i<60;i++){row=(await client.query("SELECT outcome FROM mlflow_delivery WHERE id='workerd-delivery'")).rows[0];if(row.outcome==='success')break;await delay(100);}
  assert.equal(row.outcome,'success');
  // A late producer-side dispatch mark and duplicate wakeup cannot undo a
  // completed delivery or cause a second receiver effect.
  await client.query("UPDATE mlflow_delivery SET dispatch=true WHERE id='workerd-delivery'");
  await queue.send({mlflowDeliveryId:'workerd-delivery'});
  for(let i=0;i<100 && acknowledgements.length<2;i++) await delay(100);
  assert.equal(acknowledgements.length,2);
  assert.deepEqual(acknowledgements[1],{id:'workerd-delivery',outcome:'success',terminal:true});
  row=(await client.query("SELECT outcome,dispatch FROM mlflow_delivery WHERE id='workerd-delivery'")).rows[0];
  assert.deepEqual(row,{outcome:'success',dispatch:true});
  assert.deepEqual(received,[{body:'{}',id:'workerd-delivery'}]);
  console.log('PASS bundled workerd producer, PostgreSQL, Queue wakeup and background receiver binding');
} finally {
  try { if(mf) await mf.dispose(); }
  finally {
    try { await client.end(); }
    finally { try {if(created) await admin.query(`DROP DATABASE ${database}`);} finally {await admin.end();} }
  }
}
