import { timingSafeEqual } from 'node:crypto';
import { readBounded } from './body.mjs';
import { withOrigin } from './database.mjs';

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
  async fetch(request, env) {
    const url = new URL(request.url);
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
  },
};
