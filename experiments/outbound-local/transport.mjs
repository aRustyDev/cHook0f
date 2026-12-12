import { createHash, randomUUID } from 'node:crypto';
import https from 'node:https';
import { sign } from './signature.mjs';

export const responseCap = 32;

function send(url, certificate, body, headers) {
  return new Promise((resolve, reject) => {
    const request = https.request(url, {
      ca: certificate,
      method: 'POST',
      headers: {...headers, 'content-length': body.length},
      signal: AbortSignal.timeout(3_000),
      agent: false,
    }, (response) => {
      let captured = 0;
      const result = (truncated) => ({status: response.statusCode, captured, truncated});
      response.on('data', (chunk) => {
        const observed = captured + chunk.length;
        captured = Math.min(observed, responseCap);
        if (observed > responseCap) {
          resolve(result(true));
          response.destroy();
        }
      });
      response.once('end', () => resolve(result(false)));
      response.once('error', reject);
    });
    request.once('error', reject);
    request.end(body);
  });
}

export async function dispatch({store, attempt, clock, allowed, resolveKey, certificate}) {
  const url = new URL(attempt.receiver);
  if (!allowed.has(url.href)) throw new Error('unexpected fixture destination');
  const key = await resolveKey(attempt.application_id, attempt.key_ref, attempt.key_version);
  if (!key || !key.secret || key.version !== attempt.key_version) {
    return {outcome: 'held'};
  }
  if (!await store.start(attempt)) return {outcome: 'stale'};
  const bytes = attempt.payload;
  const headers = {
    'content-type': attempt.payload_content_type,
    'x-event-id': attempt.event_id,
    'x-event-type': attempt.event_type_name,
  };
  const timestamp = Math.floor(clock() / 1_000);
  headers['x-hook0-signature'] = await sign(key.secret, bytes, headers, timestamp);
  let result;
  try {
    result = await send(url, certificate, bytes, headers);
  } catch {
    return {outcome: 'ambiguous', version: key.version};
  }
  const outcome = result.status >= 200 && result.status < 300 ? 'succeeded' :
    result.status >= 500 ? 'retry' : 'failed';
  const settled = await store.settle(attempt, outcome);
  return {...result, outcome, settled, version: key.version};
}

export async function effect(pool, route, eventId, body) {
  const sha = createHash('sha256').update(body).digest('hex');
  const {rows} = await pool.query(`
    INSERT INTO effect(route, event_id, sha, receipt) VALUES ($1, $2, $3, $4)
    ON CONFLICT (route, event_id) DO UPDATE SET sha = effect.sha
      WHERE effect.sha = EXCLUDED.sha RETURNING receipt`, [route, eventId, sha, randomUUID()]);
  return rows[0]?.receipt;
}
