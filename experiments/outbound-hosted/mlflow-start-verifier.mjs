// Private, read-only binding used by the isolated Tenjin permit Worker.
// Never mounted on the producer HTTP router.
import {timingSafeEqual} from 'node:crypto';
import {withMlflow} from './database.mjs';
import {observed} from './observability.mjs';
import {readBounded} from './body.mjs';

const identifier=/^[A-Za-z0-9_-]{1,128}$/;
const reply=status=>new Response(null,{status});

export default {
  fetch:observed('producer','verify_start',async (request,env)=>{
    if (env.MLFLOW_LOCAL_FIXTURE!=='1' || request.url!=='https://mlflow-start.example.invalid/check' ||
        request.method!=='POST') return reply(404);
    const token=/^Bearer ([A-Za-z0-9_-]{43})$/.exec(request.headers.get('authorization') ?? '')?.[1];
    if (!token || !/^[A-Za-z0-9_-]{43}$/.test(env.TRANSPORT_START_TOKEN ?? '') ||
        !timingSafeEqual(Buffer.from(token),Buffer.from(env.TRANSPORT_START_TOKEN))) return reply(403);
    let body;
    try {
      const bytes=await readBounded(request.body,1024);
      if (!bytes) return reply(413);
      body=JSON.parse(new TextDecoder('utf8',{fatal:true}).decode(bytes));
    } catch { return reply(400); }
    if (!body || Object.keys(body).sort().join(',')!=='bodySha256,epoch,id,revision,scope,subscriber,timestamp' ||
        ![body.scope,body.id,body.subscriber].every(v=>typeof v==='string' && identifier.test(v)) ||
        ![body.epoch,body.revision,body.timestamp].every(v=>Number.isSafeInteger(v) && v>0) ||
        typeof body.bodySha256!=='string' || !/^[a-f0-9]{64}$/.test(body.bodySha256)) return reply(400);
    if (body.scope!==env.MLFLOW_SCOPE) return reply(403);
    try {
      const live=await withMlflow(env.ORIGIN,store=>store.currentStart(body.scope,body.id,
        body.epoch,Math.floor(Date.now()/1000),body));
      return reply(live ? 204 : 403);
    } catch { return reply(503); }
  }),
};
