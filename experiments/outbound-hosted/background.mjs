import { observed, dispatchOutcome } from './observability.mjs';
import { withOrigin, withMlflow } from './database.mjs';
import { dispatch } from './dispatch.mjs';
import { dispatchMlflow } from './mlflow-dispatch.mjs';

const canonicalAttempt = /^[1-9][0-9]{0,18}$/;
const scanLimit = 4;
const hintGrace = 30_000;

export async function acknowledgeMlflow(message, receipt, id, result) {
  message.ack();
  if (receipt) {
    try {
      await receipt.fetch('https://receipt.example.invalid/', {
        method:'POST', body:JSON.stringify({id, outcome:result.outcome, terminal:result.terminal === true}),
      });
    } catch {
      // A fixture observer cannot reverse an acknowledgement or request retry.
    }
  }
}

function dispatchAttempt(id, env) {
  return withOrigin(env.ORIGIN, async (store) => {
    const attempt = await store.claim(id);
    if (!attempt) return;
    const result = await dispatch({
      attempt, store, clock: Date.now, receiverService: env.RECEIVER, signerService: env.SIGNER,
      receiverUrl: env.RECEIVER_URL, signerUrl: env.SIGNER_URL, signerToken: env.SIGNER_TOKEN,
      scope: env.SIGNING_SCOPE,
    });
    try { console.info('aethersprite_dispatch', {outcome: dispatchOutcome(result.outcome), settled: result.settled === true}); } catch {}
  });
}

export default {
  queue: observed('dispatch', 'queue', async (batch, env) => {
    for (const message of batch.messages) {
      if (env.MLFLOW_LOCAL_FIXTURE === '1' && typeof message.body?.mlflowDeliveryId === 'string' && /^[a-zA-Z0-9_-]{1,128}$/.test(message.body.mlflowDeliveryId)) {
        try {
          const id = message.body.mlflowDeliveryId;
          const result = await withMlflow(env.ORIGIN,async store => {
            const now = Math.floor(Date.now()/1000);
            const attempt = await store.claim(env.MLFLOW_SCOPE,id,now,now+30);
            if (!attempt) return {outcome:(await store.get(env.MLFLOW_SCOPE,id))?.outcome, terminal:true};
            return dispatchMlflow({store,attempt,env,clock:Date.now});
          });
          if ((result.terminal && ['success','failed','exhausted'].includes(result.outcome)) ||
              (result.settled && ['success','failed','pending','exhausted'].includes(result.outcome))) {
            await acknowledgeMlflow(message, env.MLFLOW_ACK_RECEIPT, id, result);
          } else message.retry();
        } catch { message.retry(); }
        continue;
      }
      const id = message.body?.attemptId;
      if (typeof id !== 'string' || !canonicalAttempt.test(id) || BigInt(id) > 9223372036854775807n) {
        message.ack();
        continue;
      }
      try {
        await dispatchAttempt(id, env);
        message.ack();
      } catch {
        message.retry();
      }
    }
  }),
  scheduled: observed('repair', 'scheduled', async (_controller, env) => {
    if (env.MLFLOW_LOCAL_FIXTURE === '1') {
      const now = Math.floor(Date.now()/1000);
      const due = await withMlflow(env.ORIGIN,store=>store.due(env.MLFLOW_SCOPE,now,scanLimit));
      for (const row of due) {
        try { await env.HINTS.send({mlflowDeliveryId:row.id}); }
        catch {
          await withMlflow(env.ORIGIN,store=>store.releaseHint(env.MLFLOW_SCOPE,row.id,now));
          try { console.warn('mlflow_hint_unconfirmed'); } catch {}
        }
      }
    }
    const candidates = await withOrigin(env.ORIGIN, (store) => store.repairCandidates(scanLimit));
    for (const {id, published_at: publishedAt} of candidates) {
      if (publishedAt === null) {
        try {
          await env.HINTS.send({attemptId: id});
          await withOrigin(env.ORIGIN, (store) => store.markPublished(id));
          continue;
        } catch {
          // The committed SQL row remains authoritative during a broker outage.
          try { console.warn('aethersprite_hint_unconfirmed'); } catch {}
        }
      } else if (Number(publishedAt) > Date.now() - hintGrace) {
        continue;
      }
      try {
        await dispatchAttempt(id, env);
      } catch {
        try { console.warn('aethersprite_repair_unsettled'); } catch {}
      }
    }
  }),
};
