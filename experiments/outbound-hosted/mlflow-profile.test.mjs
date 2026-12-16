import { test } from 'node:test';
import assert from 'node:assert/strict';
import { createHmac } from 'node:crypto';
import { mlflowHeaders } from './mlflow-profile.mjs';

test('MLflow signing preserves the exact bytes and unsigned sends omit signature', () => {
  const payload = Buffer.from(' {"snow":"☃"}\n');
  const request = {deliveryId: 'test-delivery', timestamp: 1720000000, payload};
  const unsigned = mlflowHeaders(request);
  assert.equal(unsigned['x-mlflow-signature'], undefined);
  const signed = mlflowHeaders({...request, key: 'fixture-key'});
  assert.equal(signed['x-mlflow-signature'], 'v1,' + createHmac('sha256', 'fixture-key')
    .update('test-delivery.1720000000.').update(payload).digest('base64'));
  assert.notEqual(signed['x-mlflow-signature'], mlflowHeaders({...request, key: 'fixture-key', payload: Buffer.from('{}')})['x-mlflow-signature']);
});

test('malformed identifiers, timestamps, payload and keys are rejected', () => {
  for (const bad of [{deliveryId: ''}, {timestamp: -1}, {payload: '{}'}, {key: 12}]) {
    assert.throws(() => mlflowHeaders({deliveryId: 'id', timestamp: 1, payload: Buffer.from('{}'), ...bad}), TypeError);
  }
});
