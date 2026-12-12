import { withOrigin } from './database.mjs';
import { dispatch } from './dispatch.mjs';

const canonicalAttempt = /^[1-9][0-9]{0,18}$/;
const scanLimit = 4;
const hintGrace = 30_000;

function dispatchAttempt(id, env) {
  return withOrigin(env.ORIGIN, async (store) => {
    const attempt = await store.claim(id);
    if (!attempt) return;
    const result = await dispatch({
      attempt, store, clock: Date.now, receiverService: env.RECEIVER, signerService: env.SIGNER,
      receiverUrl: env.RECEIVER_URL, signerUrl: env.SIGNER_URL, signerToken: env.SIGNER_TOKEN,
      scope: env.SIGNING_SCOPE,
    });
    console.info('aethersprite_dispatch', {id, epoch: attempt.epoch, outcome: result.outcome, settled: result.settled ?? false});
  });
}

export default {
  async queue(batch, env) {
    for (const message of batch.messages) {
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
  },
  async scheduled(_controller, env) {
    const candidates = await withOrigin(env.ORIGIN, (store) => store.repairCandidates(scanLimit));
    for (const {id, published_at: publishedAt} of candidates) {
      if (publishedAt === null) {
        try {
          await env.HINTS.send({attemptId: id});
          await withOrigin(env.ORIGIN, (store) => store.markPublished(id));
          continue;
        } catch {
          // The committed SQL row remains authoritative during a broker outage.
          console.warn('aethersprite_hint_unconfirmed', {id});
        }
      } else if (Number(publishedAt) > Date.now() - hintGrace) {
        continue;
      }
      try {
        await dispatchAttempt(id, env);
      } catch {
        console.warn('aethersprite_repair_unsettled', {id});
      }
    }
  },
};
