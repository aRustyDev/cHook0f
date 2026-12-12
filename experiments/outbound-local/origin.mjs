import { createHash, randomUUID } from 'node:crypto';

const eventType = 'status.page.published';
const uuid = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i;
const aliases = new Set(['/api/v1/event', '/api/v1/event/']);
const binary = 'application/octet-stream+base64';

function sortedStrings(value) {
  if (!value || Array.isArray(value) || typeof value !== 'object' ||
      Object.values(value).some((entry) => typeof entry !== 'string')) {
    throw new TypeError('expected a label map');
  }
  return Object.fromEntries(Object.entries(value).sort(([left], [right]) =>
    left < right ? -1 : left > right ? 1 : 0));
}

function parseEvent(input) {
  const {
    event_id: eventId = randomUUID(), application_id: app, event_type: type,
    payload, payload_content_type: contentType, occurred_at: occurred,
    labels = {}, metadata = null,
  } = input;
  if (!uuid.test(eventId) || !uuid.test(app) || type !== eventType ||
      typeof payload !== 'string' || !Number.isFinite(Date.parse(occurred))) {
    throw new TypeError('invalid event');
  }
  let bytes = Buffer.from(payload, 'utf8');
  if (contentType === 'application/json') JSON.parse(payload);
  else if (contentType === binary) {
    bytes = Buffer.from(payload, 'base64');
    if (bytes.toString('base64') !== payload) throw new TypeError('invalid base64');
  } else if (contentType !== 'text/plain') throw new TypeError('invalid content type');
  const normalizedLabels = sortedStrings(labels);
  const normalizedMetadata = metadata === null ? null : sortedStrings(metadata);
  const occurredAt = new Date(occurred).toISOString();
  const fingerprint = createHash('sha256').update(JSON.stringify([
    type, contentType, occurredAt, normalizedLabels, normalizedMetadata, bytes.toString('base64'),
  ])).digest('hex');
  return {eventId, app, type, bytes, contentType, occurredAt, normalizedLabels, normalizedMetadata, fingerprint};
}

export async function transaction(pool, run) {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    const result = await run(client);
    await client.query('COMMIT');
    return result;
  } catch (error) {
    await client.query('ROLLBACK');
    throw error;
  } finally {
    client.release();
  }
}

const summary = 'event_id, event_type_name, payload_content_type, occurred_at, received_at, labels, metadata';
const eligible = "((state = 'pending' AND due_at <= $1) OR (state = 'leased' AND lease_until <= $1))";

export function origin(pool, clock, {leaseMilliseconds = 1_000} = {}) {
  function insertMatched(client, eventId, run) {
    return client.query(`
      WITH matched AS (
        INSERT INTO attempt(event_id, run, subscription_id, receiver, key_ref, key_version, due_at)
        SELECT event.event_id, $2, subscription.id, subscription.receiver, subscription.key_ref, subscription.key_version, $3
          FROM event JOIN subscription ON subscription.application_id = event.application_id
         WHERE event.event_id = $1 AND subscription.enabled
           AND subscription.event_type = event.event_type_name
           AND event.labels @> subscription.required_labels
        RETURNING id
      )
      INSERT INTO outbox(attempt_id) SELECT id FROM matched`, [eventId, run, clock()]);
  }

  function admit(event, failBeforeCommit) {
    const {eventId, app, type, bytes, contentType, occurredAt, normalizedLabels, normalizedMetadata, fingerprint} = event;
    return transaction(pool, async (client) => {
      const receivedAt = new Date(clock()).toISOString();
      const params = [eventId, app, type, bytes, contentType, occurredAt, receivedAt,
        normalizedLabels, normalizedMetadata, fingerprint];
      const inserted = await client.query(`
        INSERT INTO event(event_id, application_id, event_type_name, payload, payload_content_type,
                          occurred_at, received_at, labels, metadata, fingerprint)
        VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
        ON CONFLICT (event_id) DO NOTHING RETURNING event_id`, params);
      if (!inserted.rowCount) {
        const {rows: [committed]} = await client.query(
          'SELECT application_id, fingerprint FROM event WHERE event_id = $1', [eventId]);
        if (committed.application_id !== app) return [409, {id: 'EventIdUnavailable'}];
        if (committed.fingerprint !== fingerprint) return [409, {id: 'EventBodyConflict'}];
        return [409, {id: 'EventAlreadyIngested'}];
      }
      await insertMatched(client, eventId, 0);
      if (failBeforeCommit) throw new Error('fixture rollback');
      return [201, {application_id: app, event_id: eventId, received_at: receivedAt}];
    });
  }

  async function request({method, url, token, body, before, after}) {
    const auth = token;
    if (!auth) return [401, {id: 'Unauthorized'}];
    if (method === 'POST' && aliases.has(url.pathname)) {
      let event;
      try {
        event = parseEvent(JSON.parse(body));
      } catch {
        return [400, {id: 'InvalidEvent'}];
      }
      if (event.app !== auth) return [403, {id: 'Forbidden'}];
      if (before === 'temporary') return [503, {id: 'TemporarilyUnavailable'}];
      try {
        const receipt = await admit(event, before === 'rollback');
        return after === 'drop' && receipt[0] === 201 ? null : receipt;
      } catch (error) {
        if (error.message !== 'fixture rollback') throw error;
        return [503, {id: 'TemporarilyUnavailable'}];
      }
    }
    if (method === 'GET' && url.searchParams.get('application_id') !== auth) {
      return [403, {id: 'Forbidden'}];
    }
    if (method === 'GET' && url.pathname === '/api/v1/events/') {
      const {rows} = await pool.query(
        `SELECT ${summary} FROM event WHERE application_id = $1 ORDER BY received_at DESC, event_id LIMIT 100`, [auth]);
      return [200, rows.map((row) => ({...row, ip: '127.0.0.1'}))];
    }
    const route = /^\/api\/v1\/events\/([0-9a-f-]+)(\/replay)?$/.exec(url.pathname);
    if (!route || !uuid.test(route[1])) return [404, {id: 'NotFound'}];
    const [, eventId, replay] = route;
    if (method === 'GET' && !replay) {
      const {rows: [row]} = await pool.query(
        `SELECT ${summary}, payload FROM event WHERE application_id = $1 AND event_id = $2`, [auth, eventId]);
      if (!row) return [404, {id: 'NotFound'}];
      return [200, {...row, ip: '127.0.0.1', payload: row.payload.toString('base64')}];
    }
    if (method === 'POST' && replay) {
      let app;
      try {
        app = JSON.parse(body)?.application_id;
      } catch {
        return [400, {id: 'InvalidReplay'}];
      }
      if (app !== auth) return [403, {id: 'Forbidden'}];
      return transaction(pool, async (client) => {
        const {rows: [event]} = await client.query(
          `UPDATE event SET latest_run = latest_run + 1 WHERE application_id = $1 AND event_id = $2
            RETURNING latest_run`, [auth, eventId]);
        if (!event) return [404, {id: 'NotFound'}];
        await insertMatched(client, eventId, event.latest_run);
        return [204, null];
      });
    }
    return [404, {id: 'NotFound'}];
  }

  async function repairCandidates(limit = 20) {
    const {rows} = await pool.query(`SELECT attempt.id, outbox.published_at FROM attempt JOIN outbox ON outbox.attempt_id = attempt.id
      WHERE ${eligible} ORDER BY due_at, id LIMIT $2`, [clock(), limit]);
    return rows;
  }

  return {
    request,
    async markPublished(id) {
      await pool.query('UPDATE outbox SET published_at = $1 WHERE attempt_id = $2', [clock(), id]);
    },
    repairCandidates,
    async repair() {
      return (await repairCandidates()).map(({id}) => id);
    },
    async claim(id) {
      const {rows: [row]} = await pool.query(`
        WITH claimed AS (
          UPDATE attempt SET state = 'leased', lease_until = $1 + $3::bigint, epoch = epoch + 1
          WHERE id = $2 AND ${eligible} RETURNING *
        )
        SELECT claimed.*, event.application_id, event.event_type_name, event.payload, event.payload_content_type
         FROM claimed JOIN event ON event.event_id = claimed.event_id`, [clock(), id, leaseMilliseconds]);
      return row;
    },
    async start(attempt) {
      const updated = await pool.query(
        `UPDATE attempt SET started_epoch = epoch, started_key_version = $4
          WHERE id = $1 AND epoch = $2 AND key_version = $4 AND state = 'leased'
            AND lease_until > $3 AND started_epoch < epoch`, [attempt.id, attempt.epoch, clock(), attempt.key_version]);
      return updated.rowCount === 1;
    },
    settle(attempt, outcome) {
      return transaction(pool, async (client) => {
        const state = outcome === 'retry' ? 'retried' : outcome;
        const updated = await client.query(
          "UPDATE attempt SET state = $1 WHERE id = $2 AND epoch = $3 AND state = 'leased' AND lease_until > $4 AND started_epoch = epoch",
          [state, attempt.id, attempt.epoch, clock()]);
        if (!updated.rowCount) return false;
        if (outcome === 'retry') {
          await client.query(`
            WITH next AS (
             INSERT INTO attempt(event_id, run, subscription_id, previous, receiver, key_ref, key_version, due_at)
             SELECT event_id, run, subscription_id, id, receiver, key_ref, key_version, $2 FROM attempt WHERE id = $1 RETURNING id
            )
            INSERT INTO outbox(attempt_id) SELECT id FROM next`, [attempt.id, clock() + 3_000]);
        }
        return true;
      });
    },
  };
}
