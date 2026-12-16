import {mlflowHeaders} from './mlflow-profile.mjs';

// This sender is intentionally limited to a disposable loopback receiver.
// The caller supplies an authenticated scope and independently approved URL.
export async function sendLocal({store, scope, attempt, receiver, allowedReceiver, keys, now}) {
  const url = new URL(receiver);
  if (receiver !== allowedReceiver || url.protocol !== 'http:' || url.hostname !== '127.0.0.1' ||
      !url.port || url.username || url.password || url.search || url.hash) throw Error('receiver is not an approved loopback endpoint');
  const keyRef = attempt.signing_key_ref;
  if (keyRef !== null && !keys.has(keyRef)) return {outcome:'held'};
  const started = await store.start(scope,attempt.id,attempt.epoch,now());
  if (!started) return {outcome:'held'};
  if (started.signing_key_ref !== keyRef) return {outcome:'held'};
  // MLflow signs the attempt's send time. The event timestamp remains in the
  // immutable payload and is not reused as a freshness timestamp.
  const headers = mlflowHeaders({deliveryId:started.id,timestamp:now(),
    payload:started.body,key:keyRef === null ? null : keys.get(keyRef)});
  let response;
  try {
    response = await fetch(url, {method:'POST',headers,body:started.body,redirect:'manual',signal:AbortSignal.timeout(3000)});
    await response.body?.cancel();
  } catch {
    return {outcome:'ambiguous'};
  }
  const outcome = response.status >= 200 && response.status < 300 ? 'success' :
    response.status === 429 || response.status >= 500 ? 'pending' : 'failed';
  const settled = await store.settle(scope,attempt.id,attempt.epoch,now(),outcome);
  return {outcome,status:response.status,settled};
}
