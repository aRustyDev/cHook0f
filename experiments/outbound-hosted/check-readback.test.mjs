import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { test } from 'node:test';
import { openItems } from './check-readback.mjs';
import { hostedConfigs } from './config.mjs';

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

function completeSample() {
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
  Object.assign(sample.receiver, {serviceId: '10000000-0000-0000-0000-000000000001', ipv4: '10.21.0.10',
    url: 'https://receiver.example.invalid/receive', connectionPolicyReceipt: evidence});
  Object.assign(sample.signer, {serviceId: '10000000-0000-0000-0000-000000000002', ipv4: '10.21.0.11',
    leafUrl: 'https://signer.example.invalid/v1/secret/data/test/key', approvalReceipt: evidence});
  return sample;
}

test('a complete synthetic record passes shape checks and unsafe drift is held', () => {
  const sample = completeSample();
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

test('the renderer requires approved inputs and creates scoped idle and active configurations', () => {
  assert.throws(() => hostedConfigs(example, 'active', '/tmp'), /hosted preflight incomplete/);
  const sample = completeSample();
  sample.window.expiresAt = '2099-01-01T00:00:00.000Z';
  sample.deployment = {
    producerName: 'aethersprite-trial-c-producer', backgroundName: 'aethersprite-trial-c-background',
    queueName: 'aethersprite-trial-c-hints', producerHostname: 'trial.example.invalid',
    signingScope: '10000000-0000-0000-0000-000000000003', secondScope: '10000000-0000-0000-0000-000000000004',
  };
  const idle = hostedConfigs(sample, 'idle', '/tmp', '/tmp/dist');
  const active = hostedConfigs(sample, 'active', '/tmp', '/tmp/dist');
  assert.deepEqual(idle.producer.routes, []);
  assert.deepEqual(idle.background.triggers.crons, []);
  assert.deepEqual(idle.background.queues.consumers, []);
  assert.equal(idle.producer.main, 'dist/producer.js');
  assert.equal(idle.producer.no_bundle, true);
  assert.equal(idle.background.workers_dev, false);
  assert.equal(active.producer.routes[0].pattern, sample.deployment.producerHostname);
  assert.equal(active.background.triggers.crons[0], '* * * * *');
  assert.equal(active.background.queues.consumers[0].queue, sample.deployment.queueName);
  assert.deepEqual(active.background.vpc_services.map((item) => item.service_id), [sample.receiver.serviceId, sample.signer.serviceId]);
});
