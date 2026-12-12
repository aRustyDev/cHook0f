import { createHash, createHmac, randomUUID, timingSafeEqual } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import { createServer } from 'node:https';
import { Readable } from 'node:stream';
import { pathToFileURL } from 'node:url';
import pg from 'pg';
import { readBounded } from './body.mjs';

const signedNames = 'content-type x-event-id x-event-type';
const uuid = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i;

function verificationKeyring(entries) {
  if (!Array.isArray(entries) || !entries.length || entries.length > 2) throw new Error('expected one or two receiver keys');
  const versions = new Set();
  return entries.map(({version, secret, acceptUntil}) => {
    const expiry = acceptUntil === undefined ? Infinity : Date.parse(acceptUntil);
    if (!Number.isSafeInteger(version) || version < 1 || versions.has(version) ||
        typeof secret !== 'string' || !/^[A-Za-z0-9+/]{43}=$/.test(secret) ||
        Buffer.from(secret, 'base64').toString('base64') !== secret ||
        (acceptUntil !== undefined && !Number.isFinite(expiry))) {
      throw new Error('invalid receiver key entry');
    }
    versions.add(version);
    return {version, secret, expiry};
  });
}

function keyVersion(signature, headerValues, payload, keyring) {
  const parsed = /^t=([0-9]{1,12}),h=([^,]+),v1=([0-9a-f]{64})$/.exec(signature ?? '');
  const now = Date.now();
  if (!parsed || parsed[2] !== signedNames || Math.abs(now - Number(parsed[1]) * 1000) > 300_000) return undefined;
  const signed = Buffer.from([parsed[1], signedNames, ...headerValues, ''].join('.'));
  const provided = Buffer.from(parsed[3], 'hex');
  const matches = keyring.filter(({secret, expiry}) => now < expiry &&
    timingSafeEqual(provided, createHmac('sha256', secret).update(signed).update(payload).digest()));
  return matches.length === 1 ? matches[0].version : undefined;
}

export function receiverHandler({pool, route, keys}) {
  const keyring = verificationKeyring(keys);
  if (!/^\/[A-Za-z0-9_-]+(?:\/[A-Za-z0-9_-]+)*$/.test(route)) throw new Error('expected an exact receiver path');
  return async function receive(request) {
    const target = new URL(request.url);
    if (request.method !== 'POST' || target.pathname !== route || target.search) return new Response(null, {status: 404});
    const [contentType, id, eventType] = signedNames.split(' ').map((name) => request.headers.get(name));
    if (!contentType || !id || !uuid.test(id) || eventType !== 'status.page.published') return new Response(null, {status: 400});
    const payload = await readBounded(request.body, 32_768);
    if (payload === null) return new Response(null, {status: 413});
    const version = keyVersion(request.headers.get('x-hook0-signature'), [contentType, id, eventType], payload, keyring);
    if (version === undefined) return new Response(null, {status: 401});
    const sha = createHash('sha256').update(payload).digest('hex');
    const {rows} = await pool.query(`
      INSERT INTO effect(route, event_id, sha, receipt, key_version) VALUES ($1, $2, $3, $4, $5)
      ON CONFLICT (route, event_id) DO UPDATE SET sha = effect.sha
        WHERE effect.sha = EXCLUDED.sha
      RETURNING receipt, key_version`, [route, id, sha, randomUUID(), version]);
    if (!rows.length) return new Response(null, {status: 409});
    return Response.json(rows[0], {headers: {'cache-control': 'no-store'}});
  };
}

export function receiverServer({key, cert, pool, route, keys, afterEffect}) {
  const handler = receiverHandler({pool, route, keys});
  return createServer({key, cert, requestTimeout: 6_000, headersTimeout: 5_000}, async (incoming, outgoing) => {
    try {
      if (!incoming.url?.startsWith('/') || incoming.url.startsWith('//')) {
        outgoing.writeHead(400).end();
        return;
      }
      const request = new Request('https://receiver.invalid' + incoming.url, {
        method: incoming.method, headers: Object.entries(incoming.headers).flatMap(([name, value]) =>
          (Array.isArray(value) ? value : [value]).map((entry) => [name, entry])),
        ...(incoming.method === 'POST' && {body: Readable.toWeb(incoming), duplex: 'half'}),
      });
      const response = await handler(request);
      if (response.ok && afterEffect && await afterEffect(request, response.clone())) {
        outgoing.destroy();
        return;
      }
      outgoing.writeHead(response.status, Object.fromEntries(response.headers)).end(Buffer.from(await response.arrayBuffer()));
    } catch {
      outgoing.writeHead(503).end();
    }
  });
}

async function main() {
  const required = ['RECEIVER_TLS_KEY_FILE', 'RECEIVER_TLS_CERT_FILE', 'RECEIVER_DATABASE_URL_FILE',
    'RECEIVER_KEYRING_FILE', 'RECEIVER_PATH', 'RECEIVER_HOST', 'RECEIVER_PORT'];
  if (required.some((name) => !process.env[name])) throw new Error('receiver configuration is incomplete');
  const [key, cert, databaseUrl, keys] = await Promise.all(required.slice(0, 4).map((name) => readFile(process.env[name])));
  const port = Number(process.env.RECEIVER_PORT);
  if (!Number.isInteger(port) || port < 1 || port > 65535) throw new Error('invalid receiver port');
  const pool = new pg.Pool({connectionString: databaseUrl.toString().trim(), max: 4, connectionTimeoutMillis: 3_000,
    statement_timeout: 3_000});
  const server = receiverServer({key, cert, pool, route: process.env.RECEIVER_PATH, keys: JSON.parse(keys)});
  server.listen(port, process.env.RECEIVER_HOST);
  for (const signal of ['SIGINT', 'SIGTERM']) process.once(signal, () => server.close(() => pool.end()));
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  await main().catch(() => {
    console.error('receiver startup failed');
    process.exitCode = 1;
  });
}
