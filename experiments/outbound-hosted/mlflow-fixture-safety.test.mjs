import assert from 'node:assert/strict';
import {spawnSync} from 'node:child_process';
import {test} from 'node:test';
import {acknowledgeMlflow} from './background.mjs';

test('fixture database URL overrides are rejected before connecting', () => {
  for (const script of ['mlflow-worker-fixture.mjs','mlflow-cross-repo.mjs','mlflow-workerd-fixture.mjs','mlflow-integrated-fixture.mjs']) {
    for (const suffix of ['?host=example.com','?hostaddr=192.0.2.1','#fragment']) {
      const result = spawnSync(process.execPath,[new URL(script,import.meta.url).pathname],{
        env:{...process.env,TENJIN_R2_LIVE:'0',TENJIN_REPO:'/unused',MLFLOW_BUILD_DIR:'/unused',
          LOCAL_POSTGRES_URL:'postgresql://fixture:fixture@127.0.0.1/fixture'+suffix},encoding:'utf8',timeout:5000,
      });
      assert.equal(result.status,1,`${script} ${suffix}`);
      assert.match(result.stderr,/loopback database without URL options required/);
    }
  }
});

test('a failed receipt observer does not retry an acknowledged message', async () => {
  const events=[];
  const message={ack(){events.push('ack');},retry(){events.push('retry');}};
  await acknowledgeMlflow(message,{async fetch(){events.push('receipt');throw Error('observer failed');}},'delivery',{outcome:'success',terminal:true});
  assert.deepEqual(events,['ack','receipt']);
});
