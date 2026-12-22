import {readSigningKey} from './dispatch.mjs';
import {mlflowHeaders} from './mlflow-profile.mjs';
import {retryDelay} from './mlflow-retry.mjs';

// Fixture-only service bindings. The reserved names cannot address a hosted
// external destination and this code has no ambient fetch fallback.
export async function dispatchMlflow({store,attempt,env,clock,random=Math.random}) {
  const secondary = attempt.subscriber === env.MLFLOW_SECONDARY_SUBSCRIBER && !!env.RECEIVER_B;
  const receiverUrl = secondary ? env.MLFLOW_RECEIVER_URL_B : env.MLFLOW_RECEIVER_URL;
  const receiverBinding = secondary ? env.RECEIVER_B : env.RECEIVER;
  let receiver;
  try {
    receiver = new URL(receiverUrl);
    if (receiver.protocol !== 'https:' || receiver.hostname !== 'mlflow-receiver.example.invalid' || receiver.port || receiver.username || receiver.password || receiver.search || receiver.hash || receiver.href !== receiverUrl || !receiverBinding) return {outcome:'held'};
  } catch { return {outcome:'held'}; }
  let key = null;
  if (attempt.signing_key_ref !== null) {
    let signer;
    try {
      signer = new URL(env.MLFLOW_SIGNER_URL);
      if (attempt.signing_key_ref !== env.MLFLOW_SIGNER_REF || signer.protocol !== 'https:' || signer.hostname !== 'mlflow-signer.example.invalid' || signer.port || signer.search || signer.hash || signer.username || signer.password || !/^\/v1\/secret\/data\/[A-Za-z0-9_/-]+$/.test(signer.pathname) || !env.SIGNER || !env.SIGNER_TOKEN || !Number.isSafeInteger(Number(env.MLFLOW_SIGNER_VERSION)) || Number(env.MLFLOW_SIGNER_VERSION) < 1) return {outcome:'held'};
    } catch { return {outcome:'held'}; }
    key = await readSigningKey(env.SIGNER,signer,env.SIGNER_TOKEN,Number(env.MLFLOW_SIGNER_VERSION));
    if (!key) return {outcome:'held'};
  }
  try {
    const started = await store.start(env.MLFLOW_SCOPE,attempt.id,attempt.epoch,Math.floor(clock()/1000));
    if (!started || started.policy_receiver !== receiver.href || started.policy_key_ref !== attempt.signing_key_ref || started.signing_key_ref !== attempt.signing_key_ref) return {outcome:'held'};
    // start() has recorded an attempt. Failed authorization is settled as a
    // bounded-delay retry, without contacting the receiver. Retries continue
    // until policy changes or the surrounding fixture is stopped.
    const deferPermit = async () => {
      const now = Math.floor(clock()/1000);
      const delay = retryDelay({attempts:started.attempts,status:500,retryAfter:null,now,random});
      const settled = await store.settle(env.MLFLOW_SCOPE,attempt.id,attempt.epoch,now,'pending',delay,'permit_unavailable');
      return {outcome:'pending',settled,permitUnavailable:true};
    };
    if (typeof env.TENJIN_PERMIT?.fetch !== 'function' || !/^[A-Za-z0-9_-]{43}$/.test(env.TENJIN_PERMIT_TOKEN ?? '') || typeof store.currentStart !== 'function') return await deferPermit();
    if (!await store.currentStart(env.MLFLOW_SCOPE,attempt.id,attempt.epoch,Math.floor(clock()/1000))) return {outcome:'held'};
    let permit;
    try {
      permit = await env.TENJIN_PERMIT.fetch('https://tenjin-permit.example.invalid/start',{
        method:'POST',headers:{'content-type':'application/json',authorization:'Bearer '+env.TENJIN_PERMIT_TOKEN},
        body:JSON.stringify({scope:env.MLFLOW_SCOPE,id:attempt.id,epoch:attempt.epoch}),redirect:'manual'});
    } catch { /* The permit request failed; settle once below. */ }
    if (permit?.status !== 204) return await deferPermit();
    if (!await store.authorizeSend(env.MLFLOW_SCOPE,started,Math.floor(clock()/1000))) return {outcome:'held'};
    const timestamp=Math.floor(clock()/1000);
    const until=Number(started.lease_until);
    if (!Number.isSafeInteger(until) || until<=timestamp+3) return {outcome:'held'};
    const headers = mlflowHeaders({deliveryId:started.id,timestamp,payload:started.body,key:key?.toString('utf8') ?? null});
    let response;
    try { response = await receiverBinding.fetch(receiver.href,{method:'POST',headers,body:started.body,redirect:'manual',signal:AbortSignal.timeout(3000)}); }
    catch {
      // The receiver may already have applied the effect. Keep the delivery
      // ID stable and persist a fenced ambiguous receipt before acknowledging.
      const now = Math.floor(clock()/1000);
      const delay = retryDelay({attempts:started.authorized_sends + 1,status:500,retryAfter:null,now,random});
      const settled = await store.settle(env.MLFLOW_SCOPE,attempt.id,attempt.epoch,now,'pending',delay,'ambiguous');
      return {outcome:started.authorized_sends + 1 >= started.send_limit ? 'exhausted' : 'pending',settled,ambiguous:true};
    }
    await response.body?.cancel();
    const outcome = response.status >= 200 && response.status < 300 ? 'success' : response.status === 429 || response.status >= 500 ? 'pending' : 'failed';
    const now = Math.floor(clock()/1000);
    const delay = outcome === 'pending' ? retryDelay({attempts:started.authorized_sends + 1,status:response.status,
      retryAfter:response.headers.get('retry-after'),now,random}) : null;
    const settled = await store.settle(env.MLFLOW_SCOPE,attempt.id,attempt.epoch,now,outcome,delay,outcome === 'pending' ? 'retryable_http' : outcome);
    return {outcome:outcome==='pending' && started.authorized_sends + 1 >= started.send_limit ? 'exhausted' : outcome,settled,status:response.status};
  } finally { key?.fill(0); }
}
