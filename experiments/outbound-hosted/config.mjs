import { createHash } from 'node:crypto';
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { relative, resolve } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { openItems } from './check-readback.mjs';

const here = fileURLToPath(new URL('.', import.meta.url));
export const compatibilityDate = '2026-12-06';
export const compatibilityFlags = ['nodejs_compat'];
const cron = '* * * * *';
const workerName = /^aethersprite-trial-[a-z0-9-]{1,36}$/;
const uuid = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/;
const domain = /^(?=.{4,253}$)(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z]{2,63}$/;

export function hostedConfigs(record, phase, dir, artifacts = resolve(here, 'dist')) {
  const open = openItems(record);
  if (open.length) throw new Error(`hosted preflight incomplete: ${open.join(', ')}`);
  if (!['idle', 'active'].includes(phase)) throw new Error('expected idle or active deployment phase');

  const {deployment, window, hyperdrive, receiver, signer} = record;
  if (!deployment || !workerName.test(deployment.producerName ?? '') || !workerName.test(deployment.backgroundName ?? '') ||
      deployment.producerName === deployment.backgroundName || !workerName.test(deployment.queueName ?? '') ||
      !domain.test(deployment.producerHostname ?? '') || !uuid.test(deployment.signingScope ?? '') ||
      !uuid.test(deployment.secondScope ?? '') || deployment.signingScope === deployment.secondScope ||
      !uuid.test(receiver.serviceId) || !uuid.test(signer.serviceId)) {
    throw new Error('missing or invalid deployment names, scope IDs, producer hostname or binding IDs');
  }
  if (deployment.producerHostname === new URL(receiver.url).hostname ||
      deployment.producerHostname === new URL(signer.leafUrl).hostname) {
    throw new Error('producer hostname must be distinct from private service identities');
  }
  const active = phase === 'active';
  const common = {
    account_id: window.testAccountId, compatibility_date: compatibilityDate, compatibility_flags: compatibilityFlags,
    workers_dev: false, preview_urls: false, no_bundle: true,
  };
  return {
    producer: {
      ...common, name: deployment.producerName, main: relative(dir, resolve(artifacts, 'producer.js')),
      hyperdrive: [{binding: 'ORIGIN', id: hyperdrive.producer.id}],
      vars: {SCOPE_A: deployment.signingScope, SCOPE_B: deployment.secondScope},
      routes: active ? [{pattern: deployment.producerHostname, zone_id: window.zoneId, custom_domain: true}] : [],
    },
    background: {
      ...common, name: deployment.backgroundName, main: relative(dir, resolve(artifacts, 'background.js')),
      hyperdrive: [{binding: 'ORIGIN', id: hyperdrive.background.id}],
      vpc_services: [{binding: 'RECEIVER', service_id: receiver.serviceId}, {binding: 'SIGNER', service_id: signer.serviceId}],
      vars: {SIGNING_SCOPE: deployment.signingScope, RECEIVER_URL: receiver.url, SIGNER_URL: signer.leafUrl},
      queues: {
        producers: [{binding: 'HINTS', queue: deployment.queueName}],
        consumers: active ? [{queue: deployment.queueName, max_batch_size: 1, max_batch_timeout: 1, max_retries: 1}] : [],
      },
      triggers: {crons: active ? [cron] : []},
    },
  };
}

if (process.argv[1] && pathToFileURL(process.argv[1]).href === import.meta.url) {
  const [path, phase, output, artifactPath = resolve(here, 'dist')] = process.argv.slice(2);
  if (!path || !output) throw new Error('usage: node config.mjs <approved-readback.json> <idle|active> <output-dir> [artifact-dir]');
  const dir = resolve(output);
  const artifacts = resolve(artifactPath);
  const record = JSON.parse(await readFile(path, 'utf8'));
  const configs = hostedConfigs(record, phase, dir, artifacts);
  const digest = (bytes) => createHash('sha256').update(bytes).digest('hex');
  for (const [label, source] of Object.entries({
    producer: 'producer.js', background: 'background.js', receiver: 'receiver/files.sha256.json',
  })) {
    const received = await readFile(resolve(artifacts, source));
    if (digest(received) !== record.artifacts[label + 'Sha256']) throw new Error(`artifact hash mismatch: ${label}`);
    if (label === 'receiver') {
      for (const [name, sha] of Object.entries(JSON.parse(received))) {
        if (!/^[a-z.-]+$/.test(name) || digest(await readFile(resolve(artifacts, 'receiver', name))) !== sha) {
          throw new Error('receiver artifact file hash mismatch');
        }
      }
    }
  }
  await mkdir(dir, {recursive: true, mode: 0o700});
  for (const [name, config] of Object.entries(configs)) {
    await writeFile(resolve(dir, name + '.generated.json'), JSON.stringify(config, null, 2) + '\n', {flag: 'wx', mode: 0o600});
  }
}
