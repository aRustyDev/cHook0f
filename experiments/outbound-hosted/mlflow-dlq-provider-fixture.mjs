// Isolated workerd Queue experiment. It does not start the Aethersprite Workers.
import assert from 'node:assert/strict';
import {setTimeout as delay} from 'node:timers/promises';
import {Miniflare,convertV4MiniflareOptions} from 'miniflare';

if (process.env.TENJIN_R2_LIVE !== '0') throw Error('live R2 must be off');
const seen=[], sourceReceipts=[];
const source=`export default {async queue(batch,env){for(const message of batch.messages){if(message.body.id==='fail')message.retry();else {message.ack();await env.SOURCE_RECEIPT.fetch('https://receipt.example.invalid/',{method:'POST',body:JSON.stringify({body:message.body,queue:batch.queue,attempts:message.attempts,acknowledged:true})});}}}}`;
const sink=`export default {async queue(batch,env){for(const message of batch.messages){await env.RECEIPT.fetch('https://receipt.example.invalid/',{method:'POST',body:JSON.stringify({body:message.body,queue:batch.queue,attempts:message.attempts})});message.ack();}}}`;
const mf=new Miniflare(convertV4MiniflareOptions({workers:[
  {name:'source',modules:true,script:source,compatibilityDate:'2026-12-06',
    queueProducers:{SOURCE:'source-q'},queueConsumers:{'source-q':{maxBatchSize:1,maxBatchTimeout:0,maxRetries:1,deadLetterQueue:'dlq-q',retryDelay:0}},
    serviceBindings:{async SOURCE_RECEIPT(request){sourceReceipts.push(await request.json());return new Response(null,{status:204});}}},
  {name:'sink',modules:true,script:sink,compatibilityDate:'2026-12-06',queueConsumers:{'dlq-q':{maxBatchSize:1,maxBatchTimeout:0}},
    serviceBindings:{async RECEIPT(request){seen.push(await request.json());return new Response(null,{status:204});}}},
]}));
try {
  const queue=await mf.getQueueProducer('SOURCE','source');
  await queue.send({id:'fail'});
  await queue.send({id:'success'});
  for(let i=0;i<100 && (!seen.length || !sourceReceipts.length);i++) await delay(100);
  assert.equal(sourceReceipts.length,1);
  assert.equal(sourceReceipts[0].body.id,'success');
  assert.equal(sourceReceipts[0].queue,'source-q');
  assert.equal(sourceReceipts[0].acknowledged,true);
  assert.equal(seen.length,1);
  assert.equal(seen[0].body.id,'fail');
  assert.equal(seen[0].queue,'dlq-q');
  assert.ok(Number.isSafeInteger(seen[0].attempts));
  // Give a successful source message time to be incorrectly forwarded.
  await delay(250);
  assert.equal(seen.length,1);
  assert.equal(sourceReceipts.length,1);
  console.log('PASS local Queue retry exhaustion routes failed message to DLQ and preserves successful source acknowledgment');
} finally {await mf.dispose();}
