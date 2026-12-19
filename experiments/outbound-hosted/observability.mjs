// Bounded local invocation telemetry; never capture request data or exceptions.
export function observed(role, operation, handler) {
  return async (...args) => {
    const start = Date.now();
    let outcome = 'error';
    try {
      const result = await handler(...args);
      outcome = result instanceof Response ? (result.status < 400 ? 'success' : [401, 403].includes(result.status) ? 'denied' : result.status < 500 ? 'client_error' : 'error') : 'completed';
      return result;
    } finally {
      try { console.info(JSON.stringify({event:'worker_invocation', role, operation, outcome, duration_ms:Math.max(0, Date.now()-start)})); } catch { /* telemetry must not affect service behavior */ }
    }
  };
}

// The ordinary transport has its own bounded outcome vocabulary.
export function dispatchOutcome(value) {
  return ['succeeded', 'retry', 'held', 'stale', 'ambiguous', 'failed'].includes(value) ? value : 'other';
}
