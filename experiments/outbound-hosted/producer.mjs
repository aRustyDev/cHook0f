import { observed } from './observability.mjs';
import { timingSafeEqual } from 'node:crypto';
import { readBounded } from './body.mjs';
import { withOrigin, withMlflow } from './database.mjs';

const aliases = new Set(['/api/v1/event', '/api/v1/event/']);
const uuid = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i;
const tokenFormat = /^[A-Za-z0-9_-]{43}$/; // unpadded base64url of 32 random bytes

function producerScope(request, env) {
  if (!uuid.test(env.SCOPE_A ?? '') || !uuid.test(env.SCOPE_B ?? '') ||
      env.SCOPE_A.toLowerCase() === env.SCOPE_B.toLowerCase() ||
      !tokenFormat.test(env.PRODUCER_TOKEN_A ?? '') || !tokenFormat.test(env.PRODUCER_TOKEN_B ?? '') ||
      env.PRODUCER_TOKEN_A === env.PRODUCER_TOKEN_B) return null;
  const token = /^Bearer ([A-Za-z0-9_-]{43})$/i.exec(request.headers.get('authorization') ?? '')?.[1];
  if (!token) return null;
  const provided = Buffer.from(token, 'ascii');
  const matchesA = timingSafeEqual(provided, Buffer.from(env.PRODUCER_TOKEN_A, 'ascii'));
  const matchesB = timingSafeEqual(provided, Buffer.from(env.PRODUCER_TOKEN_B, 'ascii'));
  return matchesA ? env.SCOPE_A : matchesB ? env.SCOPE_B : null;
}

function reply(status, result) {
  return Response.json(result, {status, headers: {'cache-control': 'no-store',
    'content-type': status >= 400 ? 'application/problem+json' : 'application/json'}});
}

export default {
  fetch: observed('producer', 'fetch', async (request, env) => {
    const url = new URL(request.url);
    if (url.hostname === 'producer.example.invalid' && env.MLFLOW_LOCAL_FIXTURE === '1' && ['/internal/mlflow/delivery','/internal/mlflow/replay','/internal/mlflow/replay-prepare','/internal/mlflow/replay-activate','/internal/mlflow/receipt'].includes(url.pathname)) {
      const scope = producerScope(request,env);
      if (!scope || scope !== env.MLFLOW_SCOPE) return reply(401,{id:'Unauthorized'});
      if (url.pathname.endsWith('/receipt')) {
        if (request.method !== 'GET' || [...url.searchParams.keys()].some(key=>key!=='id') || url.searchParams.getAll('id').length!==1) return reply(400,{id:'InvalidReceiptRequest'});
        try {
          const row=await withMlflow(env.ORIGIN,store=>store.receipt(scope,url.searchParams.get('id')));
          return row ? reply(200,row) : reply(404,{id:'NotFound'});
        } catch(error) { return reply(error instanceof TypeError ? 400 : 503,{id:'ReceiptUnavailable'}); }
      }
      if (request.method !== 'POST') return reply(404,{id:'NotFound'});
      if (request.headers.get('content-type')?.split(';')[0].trim().toLowerCase() !== 'application/json') return reply(415,{id:'UnsupportedMediaType'});
      if (url.pathname.includes('/replay')) {
        const provided = /^Bearer ([A-Za-z0-9_-]{43})$/.exec(request.headers.get('x-mlflow-replay-authorization') ?? '')?.[1];
        if (!tokenFormat.test(env.MLFLOW_REPLAY_TOKEN ?? '') || !provided || !timingSafeEqual(Buffer.from(provided,'ascii'),Buffer.from(env.MLFLOW_REPLAY_TOKEN,'ascii'))) return reply(403,{id:'Forbidden'});
      }
      if (url.pathname.endsWith('/replay-activate')) {
        const supplied=/^Bearer ([A-Za-z0-9_-]{43})$/.exec(request.headers.get('x-mlflow-activation-authorization') ?? '')?.[1];
        if (!tokenFormat.test(env.MLFLOW_ACTIVATION_TOKEN ?? '') || !supplied || !timingSafeEqual(Buffer.from(supplied,'ascii'),Buffer.from(env.MLFLOW_ACTIVATION_TOKEN,'ascii'))) return reply(403,{id:'Forbidden'});
      }
      try {
        const bytes = await readBounded(request.body,32768);
        if (bytes === null) return reply(413,{id:'EventTooLarge'});
        const data = JSON.parse(new TextDecoder().decode(bytes));
        if (url.pathname.endsWith('/replay-activate')) {
          const id=await withMlflow(env.ORIGIN,store=>store.activateReplay(scope,data.id,data.command));
          return id ? reply(200,{id}) : reply(403,{id:'Forbidden'});
        }
        if (url.pathname.endsWith('/replay-prepare')) {
          const row=await withMlflow(env.ORIGIN,async store=>{const id=await store.replay(scope,data.id,data.command,true);return id ? store.replayDetails(scope,id) : null;});
          return row ? reply(200,row) : reply(403,{id:'Forbidden'});
        }
        // The legacy direct replay path bypasses Tenjin's authorization.
        if (url.pathname.endsWith('/replay')) return reply(403,{id:'Forbidden'});
        if (typeof data.body !== 'string') return reply(400,{id:'InvalidDelivery'});
        const body = Buffer.from(data.body,'base64');
        if (body.toString('base64') !== data.body) return reply(400,{id:'InvalidDelivery'});
        JSON.parse(new TextDecoder('utf-8',{fatal:true}).decode(body));
        const row = await withMlflow(env.ORIGIN,store=>store.admit(scope,{id:data.id,subscriber:data.subscriber,
          revision:data.revision,timestamp:data.timestamp,body,signingKeyRef:data.signingKeyRef ?? null,sendBudget:env.MLFLOW_SEND_BUDGET === undefined ? 24 : Number(env.MLFLOW_SEND_BUDGET)}));
        return row ? reply(200,{id:row.id}) : reply(403,{id:'Forbidden'});
      } catch (error) {
        if (error?.message === 'admission conflict') return reply(409,{id:'Conflict'});
        return reply(error instanceof TypeError || error instanceof SyntaxError ? 400 : 503,{id:'AdmissionUnavailable'});
      }
    }
    if (request.method !== 'POST' || !aliases.has(url.pathname)) return reply(404, {id: 'NotFound'});
    const scope = producerScope(request, env);
    if (!scope) return reply(401, {id: 'Unauthorized'});
    if (request.headers.get('content-type')?.split(';')[0].trim().toLowerCase() !== 'application/json') {
      return reply(415, {id: 'UnsupportedMediaType'});
    }
    try {
      const body = await readBounded(request.body, 32_768);
      if (body === null) return reply(413, {id: 'EventTooLarge'});
      const [status, result] = await withOrigin(env.ORIGIN,
        (store) => store.request({method: request.method, url, token: scope, body}));
      return reply(status, result);
    } catch {
      return reply(503, {id: 'TemporarilyUnavailable'});
    }
  }),
};
