import { webcrypto } from 'node:crypto';

const signedNames = ['content-type', 'x-event-id', 'x-event-type'];

export async function sign(secret, body, headers, timestamp) {
  const names = signedNames.join(' ');
  const values = signedNames.map((name) => headers[name]).join('.');
  const input = Buffer.concat([Buffer.from(`${timestamp}.${names}.${values}.`), body]);
  const key = await webcrypto.subtle.importKey(
    'raw', typeof secret === 'string' ? Buffer.from(secret) : secret,
    {name: 'HMAC', hash: 'SHA-256'}, false, ['sign']);
  const mac = Buffer.from(await webcrypto.subtle.sign('HMAC', key, input)).toString('hex');
  return `t=${timestamp},h=${names},v1=${mac}`;
}
