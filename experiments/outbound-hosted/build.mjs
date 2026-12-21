import { spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { copyFile, mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { compatibilityDate, compatibilityFlags } from './config.mjs';

const here = fileURLToPath(new URL('.', import.meta.url));
const output = resolve(process.argv[2] ?? resolve(here, 'dist'));
const scratch = await mkdtemp(resolve(tmpdir(), 'aethersprite-build-'));
const config = resolve(here, '.dry-build-' + scratch.split('/').at(-1) + '.generated.json');
const digest = (bytes) => createHash('sha256').update(bytes).digest('hex');
try {
  await mkdir(output, {recursive: true});
  const manifest = {};
  const workers = ['producer', 'background'];
  if (process.env.MLFLOW_BUILD_PRIVATE_FIXTURE === '1') workers.push('mlflow-start-verifier');
  for (const name of workers) {
    await writeFile(config, JSON.stringify({
      name: 'aethersprite-trial-dry-build', main: name + '.mjs', workers_dev: false, preview_urls: false,
      compatibility_date: compatibilityDate, compatibility_flags: compatibilityFlags,
    }), {mode: 0o600, flag: 'wx'});
    const result = spawnSync(process.execPath, [
      resolve(here, 'node_modules/wrangler/bin/wrangler.js'), 'deploy', '--dry-run', '--config', config, '--outdir', scratch,
    ], {stdio: 'inherit', cwd: here, env: {...process.env, WRANGLER_LOG_PATH: resolve(scratch, 'wrangler.log'),
      WRANGLER_SEND_METRICS: 'false'}});
    if (result.error) throw result.error;
    if (result.status !== 0) throw new Error(`Worker dry build failed: ${name}`);
    await rm(config);
    const module = name + '.js';
    await copyFile(resolve(scratch, module), resolve(output, module));
    manifest[name + 'Sha256'] = digest(await readFile(resolve(output, module)));
  }
  const receiverDir = resolve(output, 'receiver');
  await mkdir(receiverDir, {recursive: true});
  const receiverManifest = {};
  for (const name of ['body.mjs', 'package.json', 'package-lock.json', 'receiver.mjs', 'receiver.sql', 'receiver-grants.sql']) {
    const bytes = await readFile(resolve(here, name));
    await writeFile(resolve(receiverDir, name), bytes);
    receiverManifest[name] = digest(bytes);
  }
  const receipt = JSON.stringify(receiverManifest, null, 2) + '\n';
  await writeFile(resolve(receiverDir, 'files.sha256.json'), receipt);
  manifest.receiverSha256 = digest(receipt);
  await writeFile(resolve(output, 'artifacts.sha256.json'), JSON.stringify(manifest, null, 2) + '\n');
  console.log(JSON.stringify(manifest));
} finally {
  await rm(config, {force: true});
  await rm(scratch, {force: true, recursive: true});
}
