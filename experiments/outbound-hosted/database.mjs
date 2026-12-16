import pg from 'pg';
import { origin } from '../outbound-local/origin.mjs';
import { mlflowStore } from './mlflow-store.mjs';

export async function withMlflow(binding, run) {
  const client = new pg.Client({connectionString:binding.connectionString, connectionTimeoutMillis:3000, statement_timeout:3000});
  try { await client.connect(); return await run(mlflowStore(client)); }
  finally { await client.end(); }
}

export async function withOrigin(binding, run) {
  const client = new pg.Client({connectionString: binding.connectionString, connectionTimeoutMillis: 3_000,
    statement_timeout: 3_000});
  try {
    await client.connect();
    // The shared transaction helper acquires/releases an invocation-local
    // client. Its caller never runs two transactions on this client at once.
    const store = origin({
      query: client.query.bind(client),
      async connect() {
        return {query: client.query.bind(client), release() {}};
      },
    }, Date.now, {leaseMilliseconds: 30_000});
    return await run(store);
  } finally {
    await client.end();
  }
}
