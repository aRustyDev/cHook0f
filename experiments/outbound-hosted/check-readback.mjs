import { readFile } from 'node:fs/promises';
import { isIPv4 } from 'node:net';
import { pathToFileURL } from 'node:url';

const present = (value) => typeof value === 'string' && value.trim().length > 0;
const hex = (length) => (value) => present(value) && new RegExp(`^[0-9a-f]{${length}}$`, 'i').test(value);
const sha256 = hex(64);
const pinnedImage = (value) => typeof value === 'string' && value.startsWith('sha256:') && sha256(value.slice(7));
const https = (value, leaf = false) => {
  try {
    const url = new URL(value);
    return url.protocol === 'https:' && url.href === value && !url.port && !url.username &&
      !url.password && !url.search && !url.hash && url.pathname !== '/' &&
      (!leaf || /^\/v1\/secret\/data\/[A-Za-z0-9_-]+(?:\/[A-Za-z0-9_-]+)*$/.test(url.pathname));
  } catch {
    return false;
  }
};

export function openItems(record, now = Date.now()) {
  const requirements = {
    profile: (v) => v === 'aethersprite-workstream-c-hosted-v1',
    candidateCommit: hex(40),
    'artifacts.producerSha256': sha256, 'artifacts.backgroundSha256': sha256, 'artifacts.receiverSha256': sha256,
    'window.testAccountId': hex(32), 'window.zoneId': hex(32),
    'window.expiresAt': (v) => present(v) && Date.parse(v) > now,
    'window.approvalReceipt': present,
    'owners.provisioner': present, 'owners.dispatcher': present, 'owners.signerCustodian': present,
    'owners.receiverOwner': present, 'owners.independentVerifier': present,
    'accountEvidence.vpcAndCron': present, 'accountEvidence.limitsAndBudget': present,
    'accountEvidence.scopedPermissions': present,
    'origin.postgresMajor': (v) => v === 16,
    'origin.originImageDigest': pinnedImage, 'origin.tunnelId': present, 'origin.tcpServiceId': present,
    'hyperdrive.producer.id': hex(32), 'hyperdrive.background.id': hex(32),
    'hyperdrive.producer.role': (v) => v === 'aethersprite_trial_admit',
    'hyperdrive.background.role': (v) => v === 'aethersprite_trial_dispatch',
    'hyperdrive.producer.cacheDisabled': (v) => v === true,
    'hyperdrive.background.cacheDisabled': (v) => v === true,
    'queue.id': hex(32), 'queue.cron': (v) => v === '* * * * *', 'queue.bindingReadback': present,
    'receiver.serviceId': present, 'receiver.ipv4': isIPv4, 'receiver.url': https,
    'receiver.port': (v) => v === 443, 'receiver.tlsVerification': (v) => v === 'verify_full',
    'receiver.connectionPolicyReceipt': present,
    'signer.serviceId': present, 'signer.ipv4': isIPv4, 'signer.leafUrl': (v) => https(v, true),
    'signer.port': (v) => v === 443, 'signer.tlsVerification': (v) => v === 'verify_full',
    'signer.wireKey': (v) => v === 'canonical-base64-text', 'signer.approvalReceipt': present,
    'releaseEvidence.roleDenials': present, 'releaseEvidence.providerReadback': present,
    'releaseEvidence.cleanupOwnerAndRetention': present,
  };
  const open = Object.entries(requirements)
    .filter(([field, validate]) => !validate(field.split('.').reduce((value, key) => value?.[key], record)))
    .map(([field]) => field);
  if (record?.hyperdrive?.producer?.id &&
      record.hyperdrive.producer.id === record.hyperdrive.background?.id) {
    open.push('hyperdrive.producer.id and hyperdrive.background.id must differ');
  }
  const serviceIds = [record?.origin?.tcpServiceId, record?.receiver?.serviceId, record?.signer?.serviceId].filter(present);
  if (new Set(serviceIds).size !== serviceIds.length) open.push('VPC Service IDs must differ');
  for (const actor of ['provisioner', 'dispatcher', 'signerCustodian', 'receiverOwner']) {
    if (record?.owners?.independentVerifier && record.owners.independentVerifier === record.owners[actor]) {
      open.push(`owners.independentVerifier must differ from owners.${actor}`);
    }
  }
  return open;
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const path = process.argv[2];
  if (!path) throw new Error('provide a redacted readback JSON file');
  const open = openItems(JSON.parse(await readFile(path, 'utf8')));
  console.log(JSON.stringify({record: open.length ? 'incomplete' : 'complete', open}, null, 2));
  process.exitCode = open.length ? 2 : 0;
}
