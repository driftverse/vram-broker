import { test } from 'node:test';
import assert from 'node:assert/strict';
import { parseMemAvailable } from '../src/probe.mjs';
import { validateState, validateWorkloadDef, defaultState } from '../src/state.mjs';
const realSleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
async function drive(h, promise) {
  let done = false; let value; let error;
  promise.then((v) => { done = true; value = v; }, (e) => { done = true; error = e; });
  for (let i = 0; i < 400 && !done; i += 1) { await realSleep(5); await h.clock.advance(500); }
  if (!done) throw new Error('promise did not settle');
  if (error) throw error;
  return value;
}

test('parseMemAvailable reads Linux MemAvailable kB and fails closed', () => {
  assert.equal(parseMemAvailable('MemTotal: 8192000 kB\nMemAvailable: 2097152 kB\n'), 2048);
  assert.equal(parseMemAvailable('MemFree: 9 kB\n'), null);
  assert.equal(parseMemAvailable('MemAvailable: bad kB'), null);
});

test('GPU probe includes injectable MemAvailable without failing GPU readings', async () => {
  const { createGpuProbe } = await import('../src/probe.mjs');
  const probe = createGpuProbe({ run: async () => ({ stdout: '4096, 100, 3996' }), readMeminfo: async () => 'MemAvailable: 1048576 kB' });
  assert.equal((await probe.snapshot()).memAvailableMiB, 1024);
  const unavailable = createGpuProbe({ run: async () => ({ stdout: '4096, 100, 3996' }), readMeminfo: async () => { throw new Error('denied'); } });
  assert.equal((await unavailable.snapshot()).memAvailableMiB, null);
});

test('MemAvailable remains available when the GPU query fails', async () => {
  const { createGpuProbe } = await import('../src/probe.mjs');
  const probe = createGpuProbe({ run: async () => { throw new Error('gpu absent'); }, readMeminfo: async () => 'MemAvailable: 1048576 kB' });
  const snapshot = await probe.snapshot();
  assert.equal(snapshot.ok, false);
  assert.equal(snapshot.memAvailableMiB, 1024);
});

test('CPU lease state is persisted and schema-validated', () => {
  const base = defaultState();
  base.workloads.musetalk.cpuCapable = true;
  base.workloads.musetalk.cpuMiB = 1024;
  base.cpuLease = { leaseId: 'lease-1', jobId: 'musetalk', holder: 'cpu', placement: 'cpu', requestedAt: 100, activeAt: 100, lastHeartbeat: 100 };
  assert.equal(validateState(base).ok, true);
  assert.equal(validateState({ ...base, cpuLease: { ...base.cpuLease, jobId: 'missing' } }).ok, false);
  assert.equal(validateState({ ...base, cpuLease: undefined }).ok, false);
});

test('allowCpuFallback prefers GPU when available', async () => {
  const { harness } = await import('./helpers/harness.mjs');
  const h = await harness({ mutate: (s) => { s.workloads.musetalk.cpuCapable = true; s.workloads.musetalk.cpuMiB = 1024; } });
  const original = h.probe.snapshot.bind(h.probe);
  h.probe.snapshot = async () => ({ ...await original(), memAvailableMiB: 4096 });
  try {
    await h.manager.start();
    const got = await drive(h, h.manager.acquireLease({ jobId: 'musetalk', allowCpuFallback: true }));
    assert.equal(got.ok, true, JSON.stringify(got));
    assert.equal(got.placement, 'gpu');
    assert.equal((await h.manager.status()).lease.placement, 'gpu');
    assert.equal((await h.store.load()).state.cpuLease, null);
  } finally { await h.stop(); }
});

test('no-wait CPU fallback is immediate when probe shows insufficient free GPU memory', async () => {
  const { harness } = await import('./helpers/harness.mjs');
  const h = await harness({ mutate: (s) => { s.workloads.sd15.cpuCapable = true; s.workloads.sd15.cpuMiB = 1024; } });
  h.probe.snapshot = async () => ({ ok: true, at: h.clock.now(), totalMiB: 4096, usedMiB: 0, freeMiB: 500, memAvailableMiB: 4096, apps: [] });
  try {
    await h.manager.start();
    const pending = h.manager.acquireLease({ jobId: 'sd15', allowCpuFallback: true, timeoutSec: 30 });
    const got = await Promise.race([pending, realSleep(100).then(() => null)]);
    assert.ok(got, 'no-wait fallback should not wait for the GPU timeout');
    assert.equal(got.ok, true);
    assert.equal(got.placement, 'cpu');
  } finally { await h.stop(); }
});

test('wait=true allows the GPU lease timeout before CPU fallback', async () => {
  const { harness } = await import('./helpers/harness.mjs');
  const h = await harness({ mutate: (s) => { s.workloads.musetalk.cpuCapable = true; s.workloads.musetalk.cpuMiB = 1024; } });
  const original = h.probe.snapshot.bind(h.probe);
  h.probe.snapshot = async () => ({ ...await original(), memAvailableMiB: 4096 });
  try {
    await h.manager.start();
    const gpu = await drive(h, h.manager.acquireLease({ jobId: 'sd15', holder: 'gpu-test' }));
    assert.equal(gpu.ok, true);
    const cpu = await drive(h, h.manager.acquireLease({ jobId: 'musetalk', wait: true, timeoutSec: 5, allowCpuFallback: true }));
    assert.equal(cpu.ok, true, JSON.stringify(cpu));
    assert.equal(cpu.placement, 'cpu');
    await h.manager.releaseLease({ leaseId: cpu.leaseId });
    await h.manager.releaseLease({ leaseId: gpu.leaseId });
  } finally { await h.stop(); }
});

test('CPU fallback coexists with a different GPU lease, persists, and excludes same-job GPU leases', async () => {
  const { harness } = await import('./helpers/harness.mjs');
  const h = await harness({ mutate: (s) => { s.workloads.musetalk.cpuCapable = true; s.workloads.musetalk.cpuMiB = 1024; } });
  const original = h.probe.snapshot.bind(h.probe);
  h.probe.snapshot = async () => ({ ...await original(), memAvailableMiB: 4096 });
  try {
    await h.manager.start();
    const gpu = await drive(h, h.manager.acquireLease({ jobId: 'sd15' }));
    assert.equal(gpu.ok, true, JSON.stringify(gpu));
    const cpu = await h.manager.acquireLease({ jobId: 'musetalk', allowCpuFallback: true });
    assert.equal(cpu.ok, true, JSON.stringify(cpu));
    assert.equal(cpu.placement, 'cpu');
    assert.equal((await h.manager.status()).lease.placement, 'gpu');
    assert.equal((await h.manager.status()).cpuLease.placement, 'cpu');
    assert.equal((await h.store.load()).state.cpuLease.leaseId, cpu.leaseId);
    assert.equal((await h.manager.acquireLease({ jobId: 'musetalk' })).ok, false);
    assert.equal((await h.manager.acquireLease({ jobId: 'musetalk', allowCpuFallback: true })).ok, false);
    await h.manager.releaseLease({ leaseId: cpu.leaseId });
    await h.manager.releaseLease({ leaseId: gpu.leaseId });
  } finally { await h.stop(); }
});

test('persisted CPU fallback lease is restored after manager restart', async () => {
  const { harness } = await import('./helpers/harness.mjs');
  const { createManager } = await import('../src/manager.mjs');
  const h = await harness({ mutate: (s) => { s.workloads.musetalk.cpuCapable = true; s.workloads.musetalk.cpuMiB = 1024; } });
  const original = h.probe.snapshot.bind(h.probe);
  h.probe.snapshot = async () => ({ ...await original(), memAvailableMiB: 4096 });
  let restarted;
  try {
    await h.manager.start();
    const gpu = await drive(h, h.manager.acquireLease({ jobId: 'sd15' }));
    assert.equal(gpu.ok, true);
    const cpu = await h.manager.acquireLease({ jobId: 'musetalk', allowCpuFallback: true });
    assert.equal(cpu.placement, 'cpu');
    await h.manager.stop();
    restarted = createManager({ store: h.store, router: h.router, ollama: h.ollama, probe: h.probe, clock: h.clock });
    await restarted.start();
    assert.equal((await restarted.status()).cpuLease.leaseId, cpu.leaseId);
    assert.equal((await restarted.heartbeatLease({ leaseId: cpu.leaseId })).ok, true);
    assert.equal((await restarted.releaseLease({ leaseId: cpu.leaseId })).ok, true);
  } finally {
    await restarted?.stop();
    await h.stop();
  }
});

test('accounting uses explicit accountingGpuMiB rather than planner fullGpuMiB', async () => {
  const { accountingGpuMiB } = await import('../src/manager.mjs');
  const workloads = [{ id: 'a', kind: 'ollama', tag: 'alpha', fullGpuMiB: 1200, accountingGpuMiB: 1500 }];
  const entries = [{ name: 'alpha:latest', sizeVramMiB: 1300, vramFraction: 1 }];
  assert.equal(accountingGpuMiB(workloads, entries), 1500);
});

test('CPU capability metadata can be enabled on an existing workload explicitly', async () => {
  const { harness } = await import('./helpers/harness.mjs');
  const h = await harness();
  try {
    await h.manager.start();
    const updated = await h.manager.updateWorkload('musetalk', { cpuCapable: true, cpuMiB: 2048 });
    assert.equal(updated.workload.cpuCapable, true);
    assert.equal(updated.workload.cpuMiB, 2048);
  } finally { await h.stop(); }
});

test('CPU fallback refuses unsupported, unreadable, and reserve-over-budget workloads', async () => {
  const { harness } = await import('./helpers/harness.mjs');
  const h = await harness({ mutate: (s) => { s.settings.cpuReserveMiB = 800; s.workloads.musetalk.cpuCapable = true; s.workloads.musetalk.cpuMiB = 1024; } });
  const original = h.probe.snapshot.bind(h.probe);
  h.probe.snapshot = async () => ({ ...await original(), memAvailableMiB: 1800 });
  try {
    await h.manager.start();
    const gpu = await drive(h, h.manager.acquireLease({ jobId: 'sd15' }));
    assert.equal(gpu.ok, true);
    const badFit = await h.manager.acquireLease({ jobId: 'musetalk', allowCpuFallback: true });
    assert.equal(badFit.ok, false);
    assert.match(badFit.reason, /insufficient CPU memory/);
    h.probe.snapshot = async () => ({ ...await original(), memAvailableMiB: null });
    const unreadable = await h.manager.acquireLease({ jobId: 'musetalk', allowCpuFallback: true });
    assert.equal(unreadable.ok, false);
    assert.match(unreadable.reason, /unavailable/);
    const unsupported = await h.manager.acquireLease({ jobId: 'sd15', allowCpuFallback: true });
    assert.equal(unsupported.ok, false);
    assert.match(unsupported.reason, /not supported/);
    assert.equal((await h.manager.status()).cpuLease, null);
    await h.manager.releaseLease({ leaseId: gpu.leaseId });
  } finally { await h.stop(); }
});

test('accountingGpuMiB counts only owned fully resident base models at max(reported, configured)', async () => {
  const { accountingGpuMiB } = await import('../src/manager.mjs');
  const workloads = [
    { id: 'a', kind: 'ollama', tag: 'alpha', fullGpuMiB: 1200 },
    { id: 'b', kind: 'ollama', tag: 'beta', fullGpuMiB: 900 },
    { id: 'c', kind: 'ollama', tag: 'gamma', fullGpuMiB: 400 },
  ];
  const entries = [
    { name: 'alpha:latest', sizeVramMiB: 1000, vramFraction: 1 },
    { name: 'beta:latest', sizeVramMiB: 1100, vramFraction: 1 },
    { name: 'alpha-g8:latest', sizeVramMiB: 300, vramFraction: 0.5 },
    { name: 'gamma:latest', sizeVramMiB: 100, vramFraction: undefined },
    { name: 'outside:latest', sizeVramMiB: 5000, vramFraction: 1 },
  ];
  assert.equal(accountingGpuMiB(workloads, entries), 2300);
});

test('CPU fallback lease is explicitly opted in and reports CPU placement', async () => {
  const { harness } = await import('./helpers/harness.mjs');
  const h = await harness({ mutate: (s) => { s.settings.cpuReserveMiB = 512; s.settings.leaseTtlSec = 30; s.workloads.musetalk.cpuCapable = true; s.workloads.musetalk.cpuMiB = 1024; } });
  const original = h.probe.snapshot.bind(h.probe);
  h.probe.snapshot = async () => ({ ...await original(), memAvailableMiB: 2048 });
  try {
    await h.manager.start();
    const gpu = await drive(h, h.manager.acquireLease({ jobId: 'sd15', holder: 'gpu-test' }));
    assert.equal(gpu.ok, true, JSON.stringify(gpu));
    const result = await h.manager.acquireLease({ jobId: 'musetalk', holder: 'cpu-test', allowCpuFallback: true });
    assert.equal(result.ok, true, JSON.stringify(result));
    assert.equal(result.placement, 'cpu');
    assert.equal((await h.manager.status()).lease.placement, 'gpu');
    assert.equal((await h.manager.status()).cpuLease.placement, 'cpu');
    const duplicate = await h.manager.acquireLease({ jobId: 'musetalk', allowCpuFallback: true });
    assert.equal(duplicate.ok, false);
    assert.match(duplicate.reason, /^busy/);
    const gpuDuplicate = await h.manager.acquireLease({ jobId: 'musetalk' });
    assert.equal(gpuDuplicate.ok, false);
    assert.match(gpuDuplicate.reason, /^busy/, 'CPU placement blocks a concurrent GPU lease for the same job');
    assert.equal((await h.manager.heartbeatLease({ leaseId: result.leaseId })).ok, true);
    await h.clock.advance(30_001);
    await h.manager.reconcile();
    assert.equal((await h.manager.status()).cpuLease, null, 'CPU lease expires through the regular TTL path');
    assert.equal((await h.manager.releaseLease({ leaseId: result.leaseId })).ok, false);
    await h.manager.releaseLease({ leaseId: gpu.leaseId });
  } finally { await h.stop(); }
});

test('workloads validate opt-in CPU fallback and estimated RAM', () => {
  const job = { ...defaultState().workloads.musetalk, cpuCapable: true, cpuMiB: 2048 };
  assert.equal(validateWorkloadDef(job).ok, true);
  assert.equal(validateWorkloadDef({ ...job, cpuMiB: -1 }).ok, false);
  assert.equal(validateWorkloadDef({ ...job, cpuCapable: 'yes' }).ok, false);
  assert.equal(defaultState().workloads.musetalk.cpuCapable, undefined);
});
