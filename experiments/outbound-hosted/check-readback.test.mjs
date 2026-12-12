import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { test } from 'node:test';
import { openItems } from './check-readback.mjs';

const example = JSON.parse(await readFile(new URL('./readback.example.json', import.meta.url)));
const now = Date.parse('2026-12-11T13:00:00Z');

test('the unbound example reports every unresolved input without printing the values', () => {
  const items = openItems(example, now);
  assert.equal(items.length, 34);
  for (const field of ['window.approvalReceipt', 'receiver.connectionPolicyReceipt', 'signer.approvalReceipt',
    'releaseEvidence.cleanupOwnerAndRetention']) {
    assert(items.includes(field));
  }
});

test('a complete synthetic record passes shape checks and unsafe drift is held', () => {
  const sha = 'f'.repeat(64);
  const hex = (n) => n.repeat(32);
  const evidence = 'synthetic-evidence-reference';
  const sample = structuredClone(example);
  Object.assign(sample, {
    candidateCommit: 'a'.repeat(40),
    artifacts: {producerSha256: sha, backgroundSha256: sha, receiverSha256: sha},
    window: {testAccountId: hex('a'), zoneId: hex('b'), expiresAt: '2026-12-11T15:00:00Z', approvalReceipt: evidence},
    owners: {provisioner: 'a', dispatcher: 'b', signerCustodian: 'c', receiverOwner: 'd', independentVerifier: 'e'},
    accountEvidence: {vpcAndCron: evidence, limitsAndBudget: evidence, scopedPermissions: evidence},
    releaseEvidence: {roleDenials: evidence, providerReadback: evidence, cleanupOwnerAndRetention: evidence},
  });
  Object.assign(sample.origin, {originImageDigest: 'sha256:' + sha, tunnelId: 'tunnel', tcpServiceId: 'tcp'});
  sample.hyperdrive.producer.id = hex('c');
  sample.hyperdrive.background.id = hex('d');
  Object.assign(sample.queue, {id: hex('e'), bindingReadback: evidence});
  Object.assign(sample.receiver, {serviceId: 'receiver', ipv4: '10.21.0.10',
    url: 'https://receiver.example.invalid/receive', connectionPolicyReceipt: evidence});
  Object.assign(sample.signer, {serviceId: 'signer', ipv4: '10.21.0.11',
    leafUrl: 'https://signer.example.invalid/v1/secret/data/test/key', approvalReceipt: evidence});
  assert.deepEqual(openItems(sample, now), []);
  sample.owners.independentVerifier = sample.owners.receiverOwner;
  sample.hyperdrive.background.id = sample.hyperdrive.producer.id;
  sample.hyperdrive.producer.cacheDisabled = false;
  sample.receiver.tlsVerification = 'disabled';
  sample.signer.serviceId = sample.receiver.serviceId;
  sample.signer.leafUrl += '?version=1';
  const drift = openItems(sample, Date.parse('2026-12-11T15:00:00Z'));
  assert.deepEqual(drift, [
    'window.expiresAt', 'hyperdrive.producer.cacheDisabled', 'receiver.tlsVerification', 'signer.leafUrl',
    'hyperdrive.producer.id and hyperdrive.background.id must differ', 'VPC Service IDs must differ',
    'owners.independentVerifier must differ from owners.receiverOwner',
  ]);
});
