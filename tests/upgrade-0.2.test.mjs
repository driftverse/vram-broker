// State files and API calls from 0.2 keep working.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { request as httpRequest } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createStateStore, defaultState } from '../src/state.mjs';
import { createAppServer } from '../src/server.mjs';

test('a 0.2 state file loads, keeps settings and moves its CPU lease', async () => {
  const dir = await mkdtemp(join(tmpdir(), 'vram-broker-up-'));
  try {
    const old = defaultState();
    for (const key of ['activeLease', 'cpuLeases', 'retirements', 'gpuQuarantine']) delete old[key];
    delete old.settings.cpuTickMs;
    for (const w of Object.values(old.workloads)) { delete w.modelId; delete w.cpuCapable; delete w.cpuMiB; }
    Object.assign(old.workloads.musetalk, { cpuCapable: true, cpuMiB: 1024 });
    old.settings.reservedMiB = 777;
    old.cpuLease = { leaseId: 'L', jobId: 'musetalk', holder: 'me', placement: 'cpu', requestedAt: 1, activeAt: 1, lastHeartbeat: 2 };
    await writeFile(join(dir, 'state.json'), JSON.stringify(old));
    const store = createStateStore({ dir });
    const { state, recovered, migrated } = await store.load();
    assert.equal(recovered, false);
    assert.equal(migrated, true);
    assert.equal(state.settings.reservedMiB, 777);
    assert.equal(state.cpuLeases.musetalk.id, 'L');
    assert.equal('cpuLease' in state, false);
    await store.save(state);
    assert.equal(JSON.parse(await readFile(join(dir, 'state.json'), 'utf8')).cpuLeases.musetalk.holder, 'me');
  } finally { await rm(dir, { recursive: true, force: true }); }
});

test('allowCpuFallback still opts in and must be a boolean; an unknown job is 404', async () => {
  const calls = [];
  const config = { localPort: 0, publicHost: 'vram.example.com', accessIssuer: '', accessAud: '', ownerEmail: '' };
  const manager = { acquireLease: async (o) => { calls.push(o); return o.jobId === 'nope' ? { ok: false, reason: 'unknown job: nope' } : { ok: true, leaseId: 'x', placement: 'cpu' }; } };
  const app = createAppServer({ manager, config, publicDir: tmpdir(), logger: { error() {} } });
  const port = await app.listen(0);
  config.localPort = port;
  const send = (job, body) => new Promise((resolve, reject) => {
    const req = httpRequest({ host: '127.0.0.1', port, method: 'POST', path: `/api/leases/${job}/acquire`, headers: { 'content-type': 'application/json', origin: `http://127.0.0.1:${port}` } }, (res) => { res.resume(); res.on('end', () => resolve(res.statusCode)); });
    req.on('error', reject); req.end(JSON.stringify(body));
  });
  try {
    assert.equal(await send('demo', { allowCpuFallback: true }), 200);
    assert.equal(calls[0].fallback, true);
    assert.equal(await send('demo', { allowCpuFallback: 'true' }), 400);
    assert.equal(calls.length, 1);
    assert.equal(await send('nope', {}), 404);
  } finally { await app.close(); }
});
