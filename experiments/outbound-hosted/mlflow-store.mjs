// Private fixture boundary. The caller authenticates scope before every call.
// No HTTP endpoint or destination is enabled by this module.
const identifier = /^[A-Za-z0-9_-]{1,128}$/;
function requireScope(scope) {
  if (typeof scope !== 'string' || !identifier.test(scope)) throw new TypeError('invalid scope');
}

export function mlflowStore(db) {
  return {
    async admit(scope, delivery) {
      requireScope(scope);
      const {id, subscriber, revision, body, timestamp, signingKeyRef = null} = delivery;
      if (!identifier.test(id ?? '') || !identifier.test(subscriber ?? '') || !Number.isSafeInteger(revision) || revision < 1 ||
          !(body instanceof Uint8Array) || !Number.isSafeInteger(timestamp) || timestamp < 0 ||
          (signingKeyRef !== null && !identifier.test(signingKeyRef))) throw new TypeError('invalid admission');
      await db.query(`INSERT INTO mlflow_delivery(id,scope,subscriber,revision,body,timestamp,signing_key_ref)
        SELECT $1,$2,$3,$4,$5,$6,$7 FROM mlflow_policy
        WHERE scope=$2 AND subscriber=$3 AND revision=$4 AND enabled
        ON CONFLICT(id) DO NOTHING`, [id,scope,subscriber,revision,body,timestamp,signingKeyRef]);
      const {rows:[row]} = await db.query('SELECT * FROM mlflow_delivery WHERE id=$1 AND scope=$2',[id,scope]);
      if (!row) return null;
      if (row.subscriber !== subscriber || row.revision !== revision || !row.body.equals(Buffer.from(body)) ||
          Number(row.timestamp) !== timestamp || row.signing_key_ref !== signingKeyRef) throw Error('admission conflict');
      return row;
    },
    async claim(scope,id,now,until) {
      requireScope(scope);
      if (!identifier.test(id ?? '') || !Number.isSafeInteger(now) || !Number.isSafeInteger(until) || until <= now) throw TypeError('invalid claim');
      const {rows:[row]} = await db.query(`UPDATE mlflow_delivery d SET epoch=d.epoch+1,lease_until=$4
        WHERE d.scope=$1 AND d.id=$2 AND d.outcome='pending' AND d.lease_until<=$3
        AND EXISTS (SELECT 1 FROM mlflow_policy p WHERE p.scope=d.scope AND p.subscriber=d.subscriber AND p.revision=d.revision AND p.enabled)
        RETURNING d.*`,[scope,id,now,until]);
      return row ?? null;
    },
    async settle(scope,id,epoch,now,outcome) {
      requireScope(scope);
      if (!identifier.test(id ?? '') || !Number.isSafeInteger(epoch) || epoch < 1 || !Number.isSafeInteger(now) || !['success','failed','pending'].includes(outcome)) throw TypeError('invalid settlement');
      const {rowCount} = await db.query(`UPDATE mlflow_delivery SET outcome=$5,lease_until=0
        WHERE scope=$1 AND id=$2 AND epoch=$3 AND started_epoch=epoch AND lease_until>$4 AND outcome='pending'`,[scope,id,epoch,now,outcome]);
      return rowCount === 1;
    },
    async start(scope,id,epoch,now) {
      requireScope(scope);
      if (!identifier.test(id ?? '') || !Number.isSafeInteger(epoch) || epoch < 1 || !Number.isSafeInteger(now)) throw TypeError('invalid start');
      // Serialize start against policy updates. A disable committed first wins.
      await db.query('BEGIN');
      try {
        const {rows:[policy]} = await db.query(`SELECT p.enabled,p.revision,p.receiver,p.signing_key_ref AS policy_key_ref FROM mlflow_policy p
          JOIN mlflow_delivery d ON d.scope=p.scope AND d.subscriber=p.subscriber
          WHERE d.scope=$1 AND d.id=$2 FOR UPDATE OF p`,[scope,id]);
        let row;
        if (policy?.enabled) {
          ({rows:[row]} = await db.query(`UPDATE mlflow_delivery SET started_epoch=epoch
            WHERE scope=$1 AND id=$2 AND epoch=$3 AND lease_until>$4 AND outcome='pending'
              AND started_epoch<epoch AND revision=$5 RETURNING *`,[scope,id,epoch,now,policy.revision]));
        }
        await db.query('COMMIT');
        return row ? {...row,policy_receiver:policy.receiver,policy_key_ref:policy.policy_key_ref} : null;
      } catch (error) {
        await db.query('ROLLBACK');
        throw error;
      }
    },
    async markDispatched(scope,id) {
      requireScope(scope);
      const {rowCount} = await db.query('UPDATE mlflow_delivery SET dispatch=true WHERE scope=$1 AND id=$2',[scope,id]);
      return rowCount === 1;
    },
    async get(scope,id) {
      requireScope(scope);
      if (!identifier.test(id ?? '')) throw TypeError('invalid identifier');
      const {rows:[row]} = await db.query('SELECT id,outcome FROM mlflow_delivery WHERE scope=$1 AND id=$2',[scope,id]);
      return row ?? null;
    },
  };
}
