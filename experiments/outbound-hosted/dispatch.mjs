import { sign } from '../outbound-local/signature.mjs';

const receiverCap = 32;
const signerCap = 2_048;
const timeout = 3_000;
const leafPattern = /^\/[A-Za-z0-9_-]+(?:\/[A-Za-z0-9_-]+)*$/;

function fixedHttps(value) {
  const url = new URL(value);
  if (url.protocol !== 'https:' || url.username || url.password ||
      url.port || url.search || url.hash || url.href !== value) {
    throw new TypeError('expected a canonical HTTPS URL on port 443');
  }
  return url;
}

async function boundedBody(response, limit) {
  const bytes = new Uint8Array(limit);
  if (!response.body) return {bytes: bytes.subarray(0, 0), truncated: false};
  const reader = response.body.getReader();
  let size = 0;
  try {
    for (;;) {
      const {done, value} = await reader.read();
      if (done) return {bytes: bytes.subarray(0, size), truncated: false};
      const available = limit - size;
      bytes.set(value.subarray(0, available), size);
      size += Math.min(available, value.length);
      if (value.length > available) {
        await reader.cancel();
        return {bytes, truncated: true};
      }
    }
  } finally {
    reader.releaseLock();
  }
}

export async function readSigningKey(binding, url, token, version) {
  url.searchParams.set('version', String(version));
  try {
    const response = await binding.fetch(url.href, {
      method: 'GET',
      redirect: 'manual',
      cache: 'no-store',
      headers: {'x-vault-token': token},
      signal: AbortSignal.timeout(timeout),
    });
    if (response.status !== 200 || response.headers.get('cache-control') !== 'no-store') {
      await response.body?.cancel();
      return null;
    }
    const {bytes, truncated} = await boundedBody(response, signerCap);
    if (truncated) return null;
    const {data} = JSON.parse(new TextDecoder().decode(bytes));
    const encoded = data?.data?.key;
    if (data?.metadata?.version !== version || typeof encoded !== 'string') return null;
    const key = Buffer.from(encoded, 'base64');
    const canonical = key.length === 32 && key.toString('base64') === encoded;
    key.fill(0);
    // Hook0's native verifiers accept text secrets. Use the canonical encoded
    // text on both sides of this profile and keep the raw bytes in Cygnus's format.
    if (canonical) return Buffer.from(encoded, 'utf8');
  } catch {
    return null;
  }
  return null;
}

export async function dispatch({
  attempt, store, clock, receiverService, signerService, receiverUrl, signerUrl, signerToken, scope,
}) {
  const receiver = fixedHttps(receiverUrl);
  const signer = fixedHttps(signerUrl);
  if (!signer.pathname.startsWith('/v1/secret/data/') || !leafPattern.test(signer.pathname)) {
    throw new TypeError('expected a canonical signer leaf');
  }
  // The PoC permits just one approved route and signer scope. No ambient fetch fallback.
  if (attempt.application_id !== scope || attempt.receiver !== receiver.href ||
      attempt.key_ref !== signer.pathname || !Number.isSafeInteger(attempt.key_version) ||
      attempt.key_version < 1 || !receiverService || !signerService || !signerToken) {
    return {outcome: 'held'};
  }
  const version = attempt.key_version;
  const key = await readSigningKey(signerService, signer, signerToken, version);
  if (!key) return {outcome: 'held'};

  const headers = {
    'content-type': attempt.payload_content_type,
    'x-event-id': attempt.event_id,
    'x-event-type': attempt.event_type_name,
  };
  try {
    if (!await store.start(attempt)) return {outcome: 'stale'};
    headers['x-hook0-signature'] = await sign(key, attempt.payload, headers, Math.floor(clock() / 1_000));
  } finally {
    key.fill(0);
  }

  let status, observed;
  try {
    const response = await receiverService.fetch(receiver.href, {
      method: 'POST',
      headers,
      body: attempt.payload,
      redirect: 'manual',
      signal: AbortSignal.timeout(timeout),
    });
    status = response.status;
    observed = await boundedBody(response, receiverCap);
  } catch {
    return {outcome: 'ambiguous', version};
  }
  const outcome = status >= 200 && status < 300 ? 'succeeded' : status >= 500 ? 'retry' : 'failed';
  const settled = await store.settle(attempt, outcome);
  return {outcome, version, status, settled, captured: observed.bytes.length, truncated: observed.truncated};
}
