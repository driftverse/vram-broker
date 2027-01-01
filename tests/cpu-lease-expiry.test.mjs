// A CPU lease whose holder went silent frees its RAM reservation; a live one is kept.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { harness } from './helpers/harness.mjs';

test('a silent CPU lease expires after leaseTtlSec; heartbeats keep it', async () => {
  const h = await harness({
    cpuMemory: { async snapshot() { return { ok: true, totalMiB: 32768, availableMiB: 32768 }; }, async availableMiB() { return 32768; } },
    mutate: (s) => { s.settings.leaseTtlSec = 30; s.workloads.sd15.fullGpuMiB = 65536; s.workloads.sd15.minUsefulGpuMiB = 65536; },
  });
  try {
    await h.manager.start();
    let got = null;
    h.manager.acquireLease({ jobId: 'sd15', holder: 'cpu', wait: true, fallback: true, cpuFallbackAfterMs: 0, timeoutSec: 60 }).then((r) => { got = r; });
    for (let i = 0; i < 400 && !got; i += 1) { await new Promise((r) => setTimeout(r, 5)); await h.clock.advance(200); }
    assert.equal(got?.ok, true, JSON.stringify(got));
    await h.clock.advance(20_000);
    assert.equal((await h.manager.heartbeatLease({ leaseId: got.leaseId })).ok, true);
    await h.clock.advance(20_000);
    await h.manager.reconcile();
    assert.equal((await h.manager.status()).cpuLeases.length, 1);
    await h.clock.advance(31_000);
    await h.manager.reconcile();
    assert.equal((await h.manager.status()).cpuLeases.length, 0);
  } finally { await h.stop(); }
});
