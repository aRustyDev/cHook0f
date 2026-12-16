import { createHmac } from 'node:crypto';

// Pure wire adapter. Admission, current destination approval and durable
// settlement remain the transport owner's responsibility.
export function mlflowHeaders({ deliveryId, timestamp, payload, key }) {
  if (typeof deliveryId !== 'string' || !/^[a-zA-Z0-9_-]{1,128}$/.test(deliveryId) ||
      !Number.isSafeInteger(timestamp) || timestamp < 0 || !(payload instanceof Uint8Array) ||
      (key != null && typeof key !== 'string')) throw new TypeError('invalid delivery');
  const headers = {'content-type': 'application/json', 'x-mlflow-delivery-id': deliveryId,
    'x-mlflow-timestamp': String(timestamp)};
  if (key != null) {
    const mac = createHmac('sha256', key).update(`${deliveryId}.${timestamp}.`).update(payload).digest('base64');
    headers['x-mlflow-signature'] = `v1,${mac}`;
  }
  return headers;
}
