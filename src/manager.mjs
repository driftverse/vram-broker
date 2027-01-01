import { LeaseQueue } from './queue.mjs';
import { createProgressTracker } from './progress.mjs';

// GPU priority manager: turns the planner's output into real placements and keeps them true.
//
// Placement apply procedure for an Ollama workload (per workload, serialised by a worker, re-entrant):
//   1. compute the plan (planner.mjs) from state + measured VRAM
//   2. make sure the CPU instance has the model loaded (required before anything leaves the GPU)
//   3. point the router at where NEW requests must go (cpu while anything is changing)
//   4. if something must leave the GPU: router.drain('gpu', drainTimeoutSec) then unload it with keep_alive 0.
//      A drain timeout never kills anything: the transition stays pending as "blocked: still serving N
//      request(s)" and is retried on a timer.
//   5. verify through /api/ps and report ACTUAL placement
// Moving onto the GPU happens only when the probe shows enough free VRAM; the router is flipped to the GPU
// only after the preload succeeded and /api/ps shows the model resident.
//
// Anti-thrash: a change of the router route needs `minDwellSec` since the previous change, unless it is forced
// (job leases, POST /api/apply). Failures back off exponentially (10 s .. 5 min).

import { randomUUID } from 'node:crypto';
import { planCpuAdmission, selectGpuHead } from './scheduler.mjs';
import { planWorkloads } from './planner.mjs';
import { variantTag } from './ollama.mjs';
import { defaultState, validateSettings, validateWorkloadDef } from './state.mjs';

const MAX_EVENTS = 100;
const FULL_GPU_FRACTION = 0.95;
// A failed GPU/CPU split is retried only once this much more GPU memory is free than when it failed.
const SPLIT_RETRY_GAIN_MIB = 300;
const FALLBACK_GPU_TOTAL_MIB = 4096;
const EXPIRY_SLACK_MIB = 128;
const BACKOFF_BASE_MS = 10_000;
const BACKOFF_MAX_MS = 300_000;
const EDITABLE_FIELDS = new Set(['name', 'layers', 'fullGpuMiB', 'minUsefulGpuMiB', 'allowPartial', 'reserveWhenIdle', 'modelId', 'cpuCapable', 'cpuMiB']);
const SUPERSEDED = Symbol('superseded');

export class ApiError extends Error {
  constructor(status, message) {
    super(message);
    this.status = status;
  }
}

const norm = (name) => (name.includes(':') ? name : `${name}:latest`);
const settleCall = (p) => p.then((value) => ({ ok: true, value }), (error) => ({ ok: false, error: String(error?.message || error?.code || error) }));
// Nothing listens on the port: no Ollama is installed or running there, so it cannot hold a model and the
// request never reached one. Any other failure (timeout, reset, 5xx) proves nothing and stays fail-closed.
const refused = (error) => error?.code === 'ECONNREFUSED' || /\bECONNREFUSED\b/.test(String(error?.message || error || ''));

export function createRealClock() {
  return {
    now: () => Date.now(),
    setTimeout(fn, ms) { const h = setTimeout(fn, ms); h.unref?.(); return h; },
    clearTimeout: (h) => clearTimeout(h),
    sleep: (ms) => new Promise((resolve) => { const h = setTimeout(resolve, ms); h.unref?.(); }),
  };
}

export function createManager({
  store, router, ollama, probe, cpuMemory = null,
  clock = createRealClock(),
  reconcileMs = 10_000, obsTtlMs = 1500, retryMs = 2000, pollMs = 500,
  gpuLoadTimeoutMs = 15 * 60 * 1000, shutdownGraceMs = 500, timingsDir = null, bootId = null,
}) {
  let state = defaultState();
  let obs = null;
  let obsPromise = null;
  let plan = null;
  let lease = null;
  let cpuTimer = null;
  let cpuAdmitting = false;
  // GPU loads the manager itself has issued. A load is a memory-allocation operation, not just an
  // HTTP call: aborting the client request does not prove Ollama stopped allocating.
  // An indeterminate operation needs explicit operator recovery; a successful load also needs fresh GPU observation.
  const loads = new Map(); // id -> { id, model, controller, startedAt, settled, outcome, error }
  const ops = new Map(); // id -> { id, model, controller } for prepare+load operations
  let quarantine = null; // { model, reason, since, loadId } mirrored to state.gpuQuarantine
  let quarantineClear = null;
  let quarantineLogged = false;
  const waitQueue = new LeaseQueue({ now: () => clock.now() });
  // "Run next" outlives one request: waiting jobs time out and ask again with a new queue entry.
  const BOOST_KEEP_MS = 120_000;
  const boosts = new Map(); // jobId|holder -> { at, seenAt }
  const boostKey = (e) => `${e.jobId}|${e.holder}`;
  let pinSeq = 0;
  const progress = createProgressTracker({ dir: timingsDir, log: (m) => log('warn', 'progress', m) });
  let bootAt = 0;
  // Background jobs (the photo review) leave the line after a short wait, do other work and ask again.
  // A client that says `returns: true` stays visible in between, with its real total waiting time.
  const RETURN_KEEP_MS = 30 * 60_000;
  const returning = new Map(); // jobId|holder -> { jobId, holder, waitingSince, seenAt }
  const boostKeep = (key) => (returning.has(key) ? RETURN_KEEP_MS : BOOST_KEEP_MS);
  let cachedExternalMiB = 0;
  let reconcileTimer = null;
  let stopped = false;
  let stopping = false;
  const pendingSaves = new Set();
  let shutdown = new AbortController();
  const events = [];
  const rt = new Map();
  const retiring = new Map(); // id -> { w, promise }
  const flags = { probeDown: null, gpuUp: null, cpuUp: null };

  // ---- small helpers -------------------------------------------------------------------------

  const R = (id) => {
    if (!rt.has(id)) {
      rt.set(id, { worker: null, dirty: false, force: false, pending: null, lastChangeAt: -Infinity, targetSig: null, wake: null, retryHandle: null, lastMessage: null, failures: 0, nextAttemptAt: 0, splitFailed: null });
    }
    return rt.get(id);
  };
  const ordered = () => state.order.map((id) => state.workloads[id]);
  const wlName = (id) => state.workloads[id]?.name || id;

  function log(level, type, message, extra = {}) {
    events.push({ t: clock.now(), level, type, message, ...extra });
    if (events.length > MAX_EVENTS) events.shift();
  }

  const labelOf = (t) => (t.mode === 'gpu' ? 'the GPU' : t.mode === 'partial' ? `a GPU/CPU split (${t.gpuLayers} layers on the GPU)` : t.mode === 'blocked' ? 'no available placement' : 'the CPU');
  const describe = (a) => (a.mode === 'gpu' ? 'the GPU' : a.mode === 'partial' ? `a split (${a.gpuLayers} layers on the GPU)` : a.mode === 'cpu' ? 'the CPU' : a.mode === 'unloaded' ? 'nowhere (not loaded)' : 'an unknown place');

  const isActive = (w) => {
    if (w.kind !== 'job') return true; // Ollama models are placement-managed, never leased
    // A job running on CPU must not hold GPU memory; it is admitted elsewhere.
    if (state.cpuLeases?.[w.id]) return false;
    return Boolean(w.reserveWhenIdle) || (lease !== null && lease.jobId === w.id);
  };

  const ownsName = (w, name) => {
    const n = norm(name);
    const base = norm(w.tag);
    return n === base || (n.startsWith(`${w.tag}-g`) && /-g\d+(:latest)?$/.test(n));
  };

  function saveSnapshot(next) {
    const run = (async () => {
      await store.save(next);
    })();
    pendingSaves.add(run);
    run.finally(() => pendingSaves.delete(run)).catch(() => {});
    return run;
  }

  function saveNow(next) {
    // Assign before awaiting: a concurrent persist/load must not write back an older snapshot.
    state = next;
    return saveSnapshot(next);
  }

  async function persist(next) {
    if (stopping) return; // never write config after shutdown began; the final state is saved explicitly
    await saveNow(next);
  }

  // ---- observation ---------------------------------------------------------------------------

  async function refresh() {
    if (obsPromise) return obsPromise;
    obsPromise = (async () => {
      const controller = shutdown;
      let onStop;
      const cancelled = new Promise((resolve) => {
        onStop = () => resolve(null);
        controller.signal.addEventListener('abort', onStop, { once: true });
        if (controller.signal.aborted) onStop();
      });
      let result;
      try {
        result = await Promise.race([
          Promise.all([probe.snapshot(), settleCall(ollama.ps('gpu')), settleCall(ollama.ps('cpu'))]),
          cancelled,
        ]);
      } finally { controller.signal.removeEventListener('abort', onStop); }
      if (!result || stopped) throw SUPERSEDED;
      const [snap, gpuPs, cpuPs] = result;
      obs = {
        at: clock.now(),
        probe: snap,
        ps: { gpu: gpuPs.ok ? gpuPs.value : null, cpu: cpuPs.ok ? cpuPs.value : null },
        errors: { gpu: gpuPs.ok ? null : gpuPs.error, cpu: cpuPs.ok ? null : cpuPs.error },
      };
      noteHealth(snap, gpuPs.ok, cpuPs.ok);
      return obs;
    })().finally(() => { obsPromise = null; });
    return obsPromise;
  }

  function noteHealth(snap, gpuUp, cpuUp) {
    const probeDown = !snap.ok;
    if (flags.probeDown !== probeDown) {
      if (probeDown) log('warn', 'probe', `Cannot read GPU memory (${snap.error}); using the configured GPU size and the last known usage.`);
      else if (flags.probeDown !== null) log('info', 'probe', 'GPU memory readings are back.');
      flags.probeDown = probeDown;
    }
    for (const [name, up] of [['gpu', gpuUp], ['cpu', cpuUp]]) {
      if (flags[`${name}Up`] !== up) {
        if (!up) log('warn', 'backend', `The ${name.toUpperCase()} Ollama instance is not answering.`);
        else if (flags[`${name}Up`] !== null) log('info', 'backend', `The ${name.toUpperCase()} Ollama instance is back.`);
        flags[`${name}Up`] = up;
      }
    }
  }

  async function observe(maxAgeMs = obsTtlMs) {
    if (obs && clock.now() - obs.at <= maxAgeMs) return obs;
    return refresh();
  }

  // ---- GPU loads and fail-closed quarantine ---------------------------------------------------

  const activeLoads = () => [...loads.values()].filter((l) => !l.settled);
  const hasRetirements = () => Object.keys(state.retirements || {}).length > 0;

  function beginOp(model) {
    const op = { id: randomUUID(), model, controller: new AbortController() };
    op.signal = op.controller.signal;
    ops.set(op.id, op);
    return op;
  }

  function endOp(op) {
    if (op?.id) ops.delete(op.id);
  }

  // A GPU load is a memory-allocation operation, not just an HTTP call. The moment one is issued the
  // GPU is quarantined: the request can still be allocating after it resolves, after the client
  // aborts, or after the manager stops. Only a fresh /api/ps can prove the GPU is in a known state.
  function beginGpuLoad(model, signal) {
    if (stopped) throw SUPERSEDED; // never start a new allocation after shutdown began
    if (quarantine || activeLoads().length || lease || hasRetirements()) throw new Error('GPU allocation blocked by quarantine, retirement or lease');
    const controller = new AbortController();
    if (signal) {
      if (signal.aborted) controller.abort(signal.reason);
      else signal.addEventListener('abort', () => controller.abort(signal.reason), { once: true });
    }
    const load = { id: randomUUID(), model, controller, startedAt: clock.now(), usedBeforeMiB: obs?.probe?.ok ? obs.probe.usedMiB : null, sent: false, settled: false, outcome: null, error: null };
    loads.set(load.id, load);
    quarantine = { model, reason: 'GPU model load in flight', since: clock.now(), loadId: load.id, ...(bootId ? { bootId } : {}) };
    router.setGpuAdmission?.(false);
    quarantineLogged = false;
    state.gpuQuarantine = quarantine;
    load.persisted = persist(state);
    return load;
  }

  function finishGpuLoad(load, outcome, error) {
    if (load.settled) return;
    load.settled = true;
    load.outcome = outcome;
    load.error = error ? String(error.message || error) : null;
    load.refused = outcome !== 'ok' && refused(error);
    // Ollama says its model process exited, so that process can no longer allocate. Checked against real memory below.
    load.crashed = outcome === 'failed' && /process has terminated/i.test(load.error || '');
    if (quarantine?.loadId === load.id) quarantine.outcome = outcome;
    return verifyQuarantine().catch(() => false);
  }

  async function liftQuarantine(reason) {
    if (!quarantine) return true;
    if (quarantineClear) return quarantineClear;
    const old = quarantine;
    quarantineClear = (async () => {
      const next = structuredClone(state);
      next.gpuQuarantine = null;
      try { await saveSnapshot(next); } catch (err) {
        log('error', 'quarantine', `Could not clear the persisted GPU quarantine: ${err.message}`);
        return false;
      }
      if (quarantine !== old || stopped) return false;
      quarantine = null;
      state.gpuQuarantine = null;
      quarantineLogged = false;
      if (!lease && !hasRetirements() && waitQueue.size === 0) router.setGpuAdmission?.(true);
      log('warn', 'quarantine', `GPU quarantine cleared (${reason}); ${old.model} was held.`, { model: old.model });
      return true;
    })();
    try { return await quarantineClear; } finally { quarantineClear = null; }
  }

  async function verifyQuarantine() {
    if (!quarantine) return true;
    const pending = quarantine;
    if (stopped) return false;
    if (activeLoads().length > 0) return false; // another allocation may still be in flight
    let snap;
    try {
      snap = await refresh();
    } catch (err) {
      if (err !== SUPERSEDED) log('warn', 'quarantine', `Could not verify the GPU quarantine: ${err.message}`);
      return false;
    }
    if (stopped) return false;
    if (quarantine !== pending) return false; // a newer load replaced the quarantine
    if (!snap.probe?.ok) return false; // cannot see the GPU: stay fail-closed
    const own = quarantine.loadId ? loads.get(quarantine.loadId) : null;
    if (own?.settled && !own.sent) return await liftQuarantine('the load was called off before it was sent');
    if (own?.settled && own.refused && refused(snap.errors.gpu)) return await liftQuarantine('no Ollama is listening, so the load never started');
    if (snap.ps.gpu === null) return false; // the GPU Ollama instance is not answering: stay fail-closed
    const model = quarantine.model;
    const present = (snap.ps.gpu || []).some((m) => norm(m.name) === norm(model));
    // An observed model can predate a failed request or appear before an allocation
    // finishes. Only a successful response to this process's own load is evidence.
    const load = quarantine.loadId ? loads.get(quarantine.loadId) : null;
    if (load && load.settled && load.outcome === 'ok') {
      return await liftQuarantine('load completed successfully and GPU was observed');
    }
    if (load?.settled && load.crashed && !present && load.usedBeforeMiB !== null && snap.probe.usedMiB <= load.usedBeforeMiB + EXPIRY_SLACK_MIB) {
      return await liftQuarantine('the load crashed and its memory is free again');
    }
    if (!quarantineLogged) {
      quarantineLogged = true;
      log('warn', 'quarantine', `GPU quarantine held: ${model} is not resident and the load may still be allocating memory.`, { model, reason: quarantine.reason });
    }
    return false;
  }

  // Attribute configured models reported by this specific GPU backend, not unrelated processes or
  // models on other instances. Ollama size_vram can omit runner buffers, so a fully resident model
  // is credited at least its measured full-process GPU requirement.
  function accountedModelGpuBytes(w, model) {
    const reported = Number(model.sizeVramBytes);
    if (!Number.isFinite(reported) || reported <= 0) return 0;
    const configured = Number(w.accountingGpuMiB ?? w.fullGpuMiB) * 1024 * 1024;
    return model.vramFraction >= FULL_GPU_FRACTION && Number.isFinite(configured) && configured > 0
      ? Math.max(reported, configured)
      : reported;
  }

  function managedGpuMiB() {
    const models = obs?.ps?.gpu;
    if (!Array.isArray(models)) return 0;
    const workloads = ordered().filter((w) => w.kind === 'ollama');
    const bytes = models.reduce((sum, m) => {
      if (typeof m.name !== 'string') return sum;
      const w = workloads.find((candidate) => ownsName(candidate, m.name));
      return w ? sum + accountedModelGpuBytes(w, m) : sum;
    }, 0);
    return Math.min(obs?.probe?.usedMiB || 0, Math.floor(bytes / (1024 * 1024)));
  }

  // Scheduling uses the residual outside managed full-process estimates. During a live lease,
  // retain the pre-lease baseline so the job's own GPU memory is not counted twice.
  function schedulingExternalMiB() {
    if (lease) return cachedExternalMiB;
    if (!obs?.probe?.ok) return cachedExternalMiB;
    cachedExternalMiB = Math.max(0, obs.probe.usedMiB - managedGpuMiB());
    return cachedExternalMiB;
  }

  // UI attribution uses the measured full-process workload estimate, excluding a live GPU lease
  // because its own configured allocation is drawn as a workload segment.
  function physicalExternalMiB() {
    if (!obs?.probe?.ok) return cachedExternalMiB;
    const jobMiB = lease?.state === 'active' ? Number(jobWorkload(lease.jobId)?.fullGpuMiB) || 0 : 0;
    return Math.max(0, obs.probe.usedMiB - managedGpuMiB() - jobMiB);
  }

  function classify(w) {
    if (!obs) return { mode: 'unknown', gpuMiB: 0, gpuLayers: 0, note: 'not observed yet' };
    const { gpu, cpu } = obs.ps;
    if (gpu === null && cpu === null) return { mode: 'unknown', gpuMiB: 0, gpuLayers: 0, note: 'neither Ollama instance answered' };
    const held = (gpu || []).filter((m) => ownsName(w, m.name));
    const onGpu = held.find((m) => m.sizeVramBytes > 0);
    if (onGpu) {
      const accountedGpuMiB = Math.floor(accountedModelGpuBytes(w, onGpu) / (1024 * 1024));
      // Partial variants use the explicit -g<layers> suffix; base tags may themselves end in digits (e.g. -100000 context).
      const variant = /-g(\d+)(:latest)?$/.exec(onGpu.name);
      if (variant || onGpu.vramFraction < FULL_GPU_FRACTION) {
        const gpuLayers = variant ? Number(variant[1]) : Math.max(1, Math.round((w.layers || 0) * onGpu.vramFraction));
        return { mode: 'partial', gpuMiB: onGpu.sizeVramMiB, accountedGpuMiB, gpuLayers, where: 'gpu', model: onGpu.name };
      }
      return { mode: 'gpu', gpuMiB: onGpu.sizeVramMiB, accountedGpuMiB, gpuLayers: null, where: 'gpu', model: onGpu.name };
    }
    const onCpu = (cpu || []).some((m) => norm(m.name) === norm(w.tag)) || held.length > 0;
    if (onCpu) return { mode: 'cpu', gpuMiB: 0, gpuLayers: 0, where: held.length ? 'gpu-instance' : 'cpu' };
    if (gpu === null || cpu === null) return { mode: 'unknown', gpuMiB: 0, gpuLayers: 0, note: `the ${gpu === null ? 'GPU' : 'CPU'} instance did not answer` };
    return { mode: 'unloaded', gpuMiB: 0, gpuLayers: 0 };
  }

  const cpuWarm = (w) => (obs?.ps?.cpu || []).some((m) => norm(m.name) === norm(w.tag));
  const routeOf = (w) => router.getPlan(w.tag)?.route ?? null;

  // What would have to change for `w` to match `target`, given the current observation?
  function evaluate(w, target) {
    const route = target.mode === 'idle' ? 'cpu' : target.mode;
    const needName = route === 'gpu' ? w.tag : route === 'partial' ? variantTag(w.tag, target.gpuLayers) : null;
    const gpuHeld = (obs.ps.gpu || []).filter((m) => ownsName(w, m.name));
    const holdsNeed = needName
      ? gpuHeld.find((m) => norm(m.name) === norm(needName) && m.sizeVramBytes > 0 && (route === 'partial' || m.vramFraction >= FULL_GPU_FRACTION))
      : null;
    const leave = gpuHeld.filter((m) => m !== holdsNeed);
    const routeVariant = route === 'partial' ? needName : undefined;
    const routed = router.getPlan(w.tag);
    const placed = route === 'cpu'
      ? leave.length === 0 && routed?.route === 'cpu'
      : Boolean(holdsNeed) && routed?.route === route && routed?.variantTag === routeVariant;
    return { route, needName, holdsNeed, leave, routeVariant, placed, settled: placed && cpuWarm(w) };
  }

  // ---- planning ------------------------------------------------------------------------------

  function buildPlanSnapshot() {
    const snap = obs?.probe;
    const gpuTotalMiB = state.settings.gpuTotalMiB ?? (snap?.ok ? snap.totalMiB : FALLBACK_GPU_TOTAL_MIB);
    const external = schedulingExternalMiB();
    return {
      ...planWorkloads({
        workloads: [...ordered()].sort((a, b) => lease?.state === 'active' ? Number(b.id === lease.jobId) - Number(a.id === lease.jobId) : 0)
          .map((w) => ({ ...w, active: isActive(w), allowPartial: w.allowPartial && !R(w.id).splitFailed })),
        gpuTotalMiB,
        reservedMiB: state.settings.reservedMiB,
        externalUsedMiB: external,
      }),
      gpuTotalMiB,
      externalMiB: external,
    };
  }

  function computePlan() {
    const snap = obs?.probe;
    // A split that failed to load is not offered again until clearly more GPU memory is free.
    for (const w of ordered()) {
      const r = R(w.id);
      if (r.splitFailed && snap?.ok && snap.freeMiB > r.splitFailed.freeMiB + SPLIT_RETRY_GAIN_MIB) {
        r.splitFailed = null;
        log('info', 'split-retry', `More GPU memory is free now; ${w.name} may try a GPU/CPU split again.`, { workload: w.id });
      }
    }
    plan = { at: clock.now(), ...buildPlanSnapshot() };
    return plan;
  }

  const placementFor = (id) => plan?.placements.find((p) => p.id === id);

  function replan({ force = false } = {}) {
    computePlan();
    for (const w of ordered()) {
      if (w.kind !== 'ollama') continue;
      const p = placementFor(w.id);
      const r = R(w.id);
      const sig = `${p.mode}:${p.gpuLayers}`;
      const changed = sig !== r.targetSig;
      if (changed) log('info', 'plan', `${w.name} should run on ${labelOf(p)}: ${p.reason}`, { workload: w.id });
      r.targetSig = sig;
      if (force) r.nextAttemptAt = 0;
      if (changed || force) kick(w.id, { force });
    }
  }

  // ---- converge workers ----------------------------------------------------------------------

  function kick(id, { force = false } = {}) {
    // Once stopped, the worker below would finish before it is assigned, and stay listed as running forever.
    if (stopped) return Promise.resolve();
    const r = R(id);
    if (force) r.force = true;
    r.dirty = true;
    if (r.worker) {
      r.wake?.();
      return r.worker;
    }
    r.worker = (async () => {
      try {
        while (r.dirty && !stopped) {
          r.dirty = false;
          try {
            await convergeOnce(id);
          } catch (err) {
            if (err !== SUPERSEDED) failed(id, err);
          }
        }
      } finally {
        r.worker = null;
      }
    })();
    return r.worker;
  }

  const checkSuperseded = (r) => { if (stopped || r.dirty || r.retired) throw SUPERSEDED; };

  async function raceSupersede(r, promise) {
    try {
      return await Promise.race([promise, new Promise((_, reject) => { r.wake = () => reject(SUPERSEDED); })]);
    } finally {
      r.wake = null;
    }
  }

  function scheduleRetry(id, ms) {
    const r = R(id);
    if (r.retryHandle || stopped) return;
    r.retryHandle = clock.setTimeout(() => { r.retryHandle = null; kick(id); }, ms);
  }

  function block(id, target, reason, humanMessage, retryInMs = retryMs) {
    const r = R(id);
    const prev = r.pending;
    r.pending = { id, since: prev?.since ?? clock.now(), target: { mode: target.mode, gpuMiB: target.gpuMiB, gpuLayers: target.gpuLayers }, blockedReason: reason, attempts: (prev?.attempts ?? 0) + 1, forced: r.force };
    if (r.lastMessage !== humanMessage) {
      log('warn', 'blocked', humanMessage, { workload: id });
      r.lastMessage = humanMessage;
    }
    scheduleRetry(id, retryInMs);
  }

  function failed(id, err) {
    const r = R(id);
    const target = placementFor(id) || { mode: 'cpu', gpuMiB: 0, gpuLayers: 0 };
    r.failures += 1;
    const wait = Math.min(BACKOFF_MAX_MS, BACKOFF_BASE_MS * 2 ** (r.failures - 1));
    r.nextAttemptAt = clock.now() + wait;
    block(id, target, `error: ${err.message}`, `Could not finish moving ${wlName(id)}: ${err.message}`, wait);
  }

  function succeed(id, w, target) {
    const r = R(id);
    if (r.pending || r.lastMessage !== `ok:${target.mode}`) log('info', 'applied', `${w.name} is now on ${labelOf(target)}.`, { workload: id });
    r.pending = null;
    r.lastMessage = `ok:${target.mode}`;
    r.force = false;
    r.failures = 0;
    r.nextAttemptAt = 0;
  }

  function setRoute(w, route, tag) {
    const cur = router.getPlan(w.tag);
    if (cur && cur.route === route && cur.variantTag === tag) return;
    router.setPlan(w.tag, { route, variantTag: tag });
    R(w.id).lastChangeAt = clock.now();
  }

  async function ensureCpuWarm(w, required) {
    if (cpuWarm(w)) return true;
    try {
      await ollama.load('cpu', w.tag);
      await refresh();
      return true;
    } catch (err) {
      if (required) throw Object.assign(new Error(`the CPU instance could not load ${w.tag}: ${err.message}`), { cpuWarmFailure: true });
      const r = R(w.id);
      r.failures += 1;
      r.nextAttemptAt = clock.now() + Math.min(BACKOFF_MAX_MS, BACKOFF_BASE_MS * 2 ** (r.failures - 1));
      log('warn', 'cpu-warm', `Could not pre-load ${w.name} on the CPU instance: ${err.message}`, { workload: w.id });
      return false;
    }
  }

  async function convergeOnce(id) {
    const w = state.workloads[id];
    if (!w || w.kind !== 'ollama') return;
    const r = R(id);
    const target = placementFor(id);
    if (!target) return;
    await refresh();
    checkSuperseded(r);

    const ev = evaluate(w, target);
    const { route, needName, holdsNeed, leave, routeVariant } = ev;

    if (ev.placed) {
      succeed(id, w, target);
      if (!cpuWarm(w)) await ensureCpuWarm(w, false);
      return;
    }

    // Anti-thrash: changing the route needs the dwell time since the previous change, unless forced.
    const dwellMs = state.settings.minDwellSec * 1000;
    const sinceChange = clock.now() - r.lastChangeAt;
    if (!r.force && (routeOf(w) ?? 'cpu') !== route && sinceChange < dwellMs) {
      const remainingMs = dwellMs - sinceChange;
      return block(id, target, `holding for ${Math.ceil(remainingMs / 1000)} s to avoid thrashing before moving ${w.name} to ${labelOf(target)}`,
        `Holding ${w.name} in place for the minimum ${state.settings.minDwellSec} s between moves before sending it to ${labelOf(target)}`, remainingMs);
    }

    if (route === 'cpu' || leave.length) {
      try {
        await ensureCpuWarm(w, true);
      } catch (err) {
        if (!err.cpuWarmFailure) throw err;
        return block(id, target, `blocked: ${err.message}`, `Not moving ${w.name} off the GPU: ${err.message}`);
      }
      checkSuperseded(r);
      setRoute(w, 'cpu');
    }

    if (leave.length) {
      try {
        await raceSupersede(r, router.drain('gpu', state.settings.drainTimeoutSec * 1000));
      } catch (err) {
        if (err === SUPERSEDED) throw err;
        if (err.code === 'DRAIN_TIMEOUT') {
          const n = err.inflight;
          return block(id, target, `blocked: still serving ${n} request(s)`, `Waiting for ${n} request${n === 1 ? '' : 's'} to finish before moving ${w.name} to ${labelOf(target)}`);
        }
        throw err;
      }
      checkSuperseded(r);
      for (const m of leave) await ollama.unload('gpu', m.name);
      await refresh();
      const still = (obs.ps.gpu || []).filter((m) => leave.some((l) => norm(l.name) === norm(m.name)));
      if (still.length) return block(id, target, `blocked: the GPU instance still lists ${still[0].name}`, `${w.name} did not leave the GPU instance after being unloaded; will retry.`);
    }

    if (route === 'cpu') {
      setRoute(w, 'cpu');
      return succeed(id, w, target);
    }

    if (!holdsNeed) {
      if (hasRetirements()) return block(id, target, 'blocked: GPU retirement pending', `Not loading ${w.name} while a removed workload is retiring.`);
      const snap = obs.probe;
      if (!snap.ok) return block(id, target, `blocked: GPU probe unavailable (${snap.error})`, `Not moving ${w.name} onto the GPU: cannot read GPU memory.`);
      if (snap.freeMiB < target.gpuMiB) {
        return block(id, target, `blocked: waiting for GPU memory (need ${target.gpuMiB} MiB, ${snap.freeMiB} MiB free)`, `Waiting for ${target.gpuMiB - snap.freeMiB} MiB of GPU memory to be freed before moving ${w.name} to ${labelOf(target)}`);
      }
      if (quarantine) {
        const ok = await verifyQuarantine().catch(() => false);
        if (!ok) return block(id, target, `blocked: GPU quarantined (${quarantine.reason})`, `Not moving ${w.name} onto the GPU: the GPU is quarantined after a load that may still allocate memory (${quarantine.model}).`);
      }
      const op = beginOp(needName);
      try {
        if (route === 'partial') await ollama.ensureVariant({ base: w.tag, gpuLayers: target.gpuLayers }, { signal: op.signal });
        checkSuperseded(r);
        if (lease) return block(id, target, 'blocked: GPU lease in progress', `Not loading ${w.name} while a GPU lease is in progress.`);
        const load = beginGpuLoad(needName, op.signal);
        let loadOk = false;
        try {
          await load.persisted;
          checkSuperseded(r);
          if (stopped || lease || op.signal.aborted) throw SUPERSEDED;
          load.sent = true;
          await ollama.load('gpu', needName, { signal: load.controller.signal, timeoutMs: gpuLoadTimeoutMs });
          loadOk = true;
          // The first refresh may have started before the load completed.
          await refresh();
          await refresh();
          await finishGpuLoad(load, 'ok');
        } catch (err) {
          const aborted = Boolean(op?.signal?.aborted);
          finishGpuLoad(load, loadOk ? 'ok' : (aborted ? 'aborted' : 'failed'), err);
          if (aborted && stopped) throw SUPERSEDED;
          throw err;
        } finally {
          endOp(op);
        }
        checkSuperseded(r);
      } catch (err) {
        if (err === SUPERSEDED || route !== 'partial') throw err;
        // A split can fail even when the weights fit: the compute buffers scale with the context window.
        // Remember it for the current amount of free memory, run on the CPU, and say why.
        r.splitFailed = { freeMiB: snap.freeMiB };
        try { await ollama.unload('gpu', needName); } catch { /* it never loaded */ }
        log('warn', 'split-failed', `${w.name} could not load as a GPU/CPU split (${err.message}). Running on the CPU until more GPU memory is free.`, { workload: id });
        r.pending = null;
        replan();
        return;
      }
      const entry = (obs.ps.gpu || []).find((m) => norm(m.name) === norm(needName));
      if (!entry || entry.sizeVramBytes === 0) {
        return block(id, target, 'blocked: preload finished but the model is not resident on the GPU', `${w.name} loaded on the GPU instance but Ollama kept it on the CPU; not routing to the GPU.`);
      }
      if (route === 'gpu' && entry.vramFraction < FULL_GPU_FRACTION) {
        await ollama.unload('gpu', needName);
        return block(id, target, `blocked: Ollama placed only ${Math.round(entry.vramFraction * 100)}% on the GPU`, `Ollama could only put ${Math.round(entry.vramFraction * 100)}% of ${w.name} on the GPU, so it was unloaded again.`);
      }
    }

    setRoute(w, route, routeVariant);
    succeed(id, w, target);
    if (!cpuWarm(w)) await ensureCpuWarm(w, false);
  }

  // Retire the GPU copy; leave the CPU copy alone because CPU requests may continue using it.
  function retire(w) {
    const existing = retiring.get(w.id);
    if (existing?.running) return existing.promise;
    const entry = { w, running: true, promise: null };
    entry.promise = (async () => {
      try {
        router.setPlan(w.tag, { route: 'cpu' });
        // No old worker may race retirement or issue a late GPU route.
        const worker = rt.get(w.id)?.worker;
        if (worker) await worker;
        if (stopped) return;
        if (quarantine || activeLoads().length) return;
        await refresh();
        if (obs.ps.gpu === null || obs.ps.cpu === null) return;
        const onGpu = (obs.ps.gpu || []).filter((m) => ownsName(w, m.name));
        if (onGpu.length) {
          try {
            await router.drain('gpu', state.settings.drainTimeoutSec * 1000);
          } catch (err) {
            if (err.code !== 'DRAIN_TIMEOUT') throw err;
            log('warn', 'blocked', `Waiting for ${err.inflight} request${err.inflight === 1 ? '' : 's'} to finish before unloading the removed model ${w.name}`, { workload: w.id });
            return;
          }
          if (stopped) return;
          for (const m of onGpu) await ollama.unload('gpu', m.name);
        }
        if (stopped) return;
        await refresh();
        if (obs.ps.gpu === null || obs.ps.gpu.some(m => ownsName(w, m.name))) return;
        const next = structuredClone(state);
        delete next.retirements[w.id];
        await saveSnapshot(next);
        if (stopped) return;
        delete state.retirements[w.id];
        router.clearPlan(w.tag);
        retiring.delete(w.id);
        rt.delete(w.id);
        if (!hasRetirements() && !lease && !quarantine && waitQueue.size === 0) router.setGpuAdmission?.(true);
        log('info', 'removed', `${w.name} was removed and unloaded.`, { workload: w.id });
      } catch (err) {
        log('error', 'removed', `Could not fully unload the removed model ${w.name}: ${err.message}`, { workload: w.id });
      } finally {
        entry.running = false;
      }
    })();
    retiring.set(w.id, entry);
    return entry.promise;
  }

  async function idle() {
    for (;;) {
      const running = [...rt.values()].map((r) => r.worker).filter(Boolean);
      running.push(...[...retiring.values()].filter((e) => e.running).map((e) => e.promise));
      if (!running.length) return;
      await Promise.allSettled(running);
    }
  }

  // ---- job leases ----------------------------------------------------------------------------

  const jobWorkload = (jobId = 'musetalk') => {
    const w = state.workloads[jobId];
    return w && w.kind === 'job' ? w : null;
  };

  const jobPriority = (jobId) => {
      const jobs = ordered().filter((w) => w.kind === 'job').map((w) => w.id);
      const index = jobs.indexOf(jobId);
      return index === -1 ? Number.MAX_SAFE_INTEGER : index;
    };

    const cpuLeaseFor = (jobId) => state.cpuLeases?.[jobId] || null;
    const cpuClaims = new Set(); // synchronous guard: two concurrent fallbacks must not double-admit a job

    function busyReason() {
      const head = waitQueue.head(clock.now());
      return `busy: lease held by ${lease?.holder || (head ? `a queued request (${head.jobId}/${head.holder})` : 'a queued request')}`;
    }

    // Record that a job is running on CPU. This deliberately does not reserve GPU memory: the whole
    // point is to free the GPU. The lease is persisted so a restart keeps the job out of the GPU queue
    // and the owner can release/heartbeat it exactly like a GPU lease.
    const cpuLeaseMiB = (cpuLease) => Number.isFinite(cpuLease?.cpuMiB) && cpuLease.cpuMiB > 0
      ? cpuLease.cpuMiB
      : Number(jobWorkload(cpuLease?.jobId)?.cpuMiB) || 0;
    const activeCpuMiB = () => Object.values(state.cpuLeases || {}).reduce((sum, cpuLease) => sum + cpuLeaseMiB(cpuLease), 0);

    async function grantCpuLease({ jobId, holder, queuedAt, reason, cpuMiB = null, modelId = null, source = 'fallback' }) {
          // A CPU lease is independent of GPU memory and may coexist with an active GPU lease:
          // the GPU job keeps its lease (never preempted) while the other job runs on CPU.
          if (lease && lease.jobId === jobId) {
            return { ok: false, reason: 'this job already holds a GPU lease' };
          }
          if (cpuClaims.has(jobId)) return { ok: false, reason: 'a CPU fallback is already being recorded for this job' };
          const existing = cpuLeaseFor(jobId);
          if (existing) return { ok: false, reason: `job is already running on CPU (lease ${existing.id})`, code: 'cpu_lease', leaseId: existing.id };
          const job = jobWorkload(jobId);
          if (!job?.cpuCapable) return { ok: false, reason: 'job is not CPU-capable', code: 'cpu_unsupported' };
          const need = Number.isFinite(cpuMiB) && cpuMiB > 0 ? cpuMiB : job.cpuMiB;
          if (!Number.isFinite(need) || need <= 0) return { ok: false, reason: 'job has no CPU memory estimate', code: 'cpu_unsupported' };
          cpuClaims.add(jobId);
          try {
            if (source === 'auto' && !cpuMemory) return { ok: false, reason: 'CPU memory source is unavailable', code: 'cpu_unavailable' };
            if (cpuMemory) {
              const snap = await cpuMemory.snapshot();
              if (!snap.ok) return { ok: false, reason: `CPU memory unavailable: ${snap.error}`, code: 'cpu_unavailable' };
              const reserved = state.settings.cpuReserveMiB ?? 0;
              const available = Math.max(0, snap.availableMiB - reserved - activeCpuMiB());
              if (need > available) {
                return { ok: false, reason: `not enough CPU memory (need ${need} MiB, ${available} MiB available)`, code: 'cpu_memory' };
              }
            }
            const now = clock.now();
            const cpuLease = {
              id: randomUUID(), jobId, holder, mode: 'cpu', state: 'active',
              requestedAt: now, lastHeartbeat: now, queuedAt, fallbackReason: reason, ...(bootId ? { bootId } : {}),
              cpuMiB: need, modelId: modelId ?? job.modelId ?? jobId, source,
            };
            const next = structuredClone(state);
            next.cpuLeases = { ...(next.cpuLeases || {}), [jobId]: cpuLease };
            const previous = state;
            state = next;
            try {
              await saveSnapshot(next);
            } catch (err) {
              state = previous;
              log('error', 'lease', `Could not persist the CPU fallback lease for ${jobId}: ${err.message}`);
              return { ok: false, reason: `cpu lease persistence failed; GPU remains free (${err.message})` };
            }
            // Any queued request for this job is subsumed by the CPU admission.
            waitQueue.removeWhere((e) => e.jobId === jobId);
            replan({ force: true });
            log('warn', 'lease', `${job.name} is running on CPU instead of the GPU (${reason}).`, { workload: jobId, leaseId: cpuLease.id, source });
            return { ok: true, leaseId: cpuLease.id, fallback: 'cpu', placement: 'cpu', jobId, holder, waitedMs: Math.max(0, now - queuedAt), reason, lease: cpuLease };
          } finally {
            cpuClaims.delete(jobId);
          }
        }

    function scheduleCpuTick() {
      if (stopped) return;
      if (cpuTimer) clock.clearTimeout(cpuTimer);
      const ms = Number(state.settings.cpuTickMs) > 0 ? state.settings.cpuTickMs : 500;
      cpuTimer = clock.setTimeout(() => {
        cpuTimer = null;
        admitCpuWaiters().finally(() => {
          if (!stopped) scheduleCpuTick();
        });
      }, ms);
      cpuTimer?.unref?.();
    }

    async function admitCpuWaiters() {
      if (stopped || cpuAdmitting || !cpuMemory) return;
      cpuAdmitting = true;
      try {
        const now = clock.now();
        const entries = waitQueue.snapshot(now)
          .filter((entry) => !entry.expired)
          .map((entry) => {
            const job = jobWorkload(entry.jobId);
            return {
              ...entry,
              cpuCapable: Boolean(job?.cpuCapable && entry.cpuCapable),
              cpuMiB: Number(job?.cpuMiB) || 0,
              modelId: job?.modelId || entry.jobId,
            };
          });
        if (entries.length === 0) return;
        const head = selectGpuHead(entries, (entry) => placementFor(entry.jobId).mode === 'gpu');
        const cpuReadyEntries = entries.filter((entry) => !entry.fallbackRequested || entry.waitedMs >= entry.fallbackAfterMs);
        const mem = await cpuMemory.snapshot();
        if (!mem.ok) return;
        const reserved = state.settings.cpuReserveMiB ?? 0;
        const available = Math.max(0, mem.availableMiB - reserved - activeCpuMiB());
        const plan = planCpuAdmission({ waiters: cpuReadyEntries, gpuHeadId: head?.id, cpuAvailableMiB: available });
        for (const id of plan.cpu) {
          const entry = cpuReadyEntries.find((candidate) => candidate.id === id);
          if (!entry) continue;
          const got = await grantCpuLease({
            jobId: entry.jobId,
            holder: entry.holder,
            queuedAt: entry.queuedAt,
            reason: 'GPU busy; CPU admission',
            source: entry.fallbackRequested ? 'fallback' : 'auto',
            modelId: entry.modelId,
            cpuMiB: entry.cpuMiB,
          });
          if (!got.ok) {
            log('warn', 'schedule', `CPU admission stopped at ${entry.jobId}: ${got.reason}`, { code: got.code });
            break;
          }
        }
      } catch (err) {
        log('error', 'schedule', `CPU admission tick failed: ${err.message}`);
      } finally {
        cpuAdmitting = false;
      }
    }

    async function acquireLease({ holder = 'unknown', jobId = 'musetalk', wait = false, timeoutSec, signal, fallback = false, cpuFallbackAfterMs, modelId = null, canYield = false, returns = false } = {}) {
      const job = jobWorkload(jobId);
      if (!job) return { ok: false, reason: `unknown job: ${jobId}` };
      const resolvedModelId = modelId || job.modelId || jobId;
      const resolvedModelPriority = jobWorkload(resolvedModelId) ? jobPriority(resolvedModelId) : jobPriority(jobId);
      // CPU execution is opt-in per acquire request, then gated by the workload's declared capability.
      const cpuAllowed = fallback === true && Boolean(job.cpuCapable);
      const explicitFallback = cpuAllowed;
      const timeoutMs = (timeoutSec ?? state.settings.leaseAcquireTimeoutSec) * 1000;
      const startedAt = clock.now();
      const deadline = startedAt + timeoutMs;
      const fallbackAfterMs = explicitFallback
        ? Math.max(0, cpuFallbackAfterMs ?? timeoutMs)
        : cpuAllowed ? 0 : null;
      const attemptCpuFallback = async (reason) => {
        const result = await grantCpuLease({ jobId, holder, queuedAt: startedAt, reason, source: explicitFallback ? 'fallback' : 'auto', modelId: resolvedModelId });
        // Keep the waiter queued when RAM is temporarily short. The same lease request can
        // retry on the next poll; deadline handling below remains the final cutoff.
        if (!result.ok && result.code === 'cpu_memory' && clock.now() < deadline) return null;
        return result;
      };
      const timeoutReason = () => {
      const blockers = [...rt.values()].filter((r) => r.pending).map((r) => r.pending.blockedReason);
      if (quarantine) blockers.push(`GPU quarantined (${quarantine.model}: ${quarantine.reason})`);
      if (hasRetirements()) blockers.push('GPU retirement pending');
      const snap = obs.probe;
      const have = snap.ok ? `${snap.freeMiB} MiB free` : `GPU probe unavailable: ${snap.error}`;
      return `timed out after ${Math.round(timeoutMs / 1000)} s waiting for ${job.fullGpuMiB} MiB of GPU memory (${have}${blockers.length ? `; ${blockers.join('; ')}` : ''})`;
    };

      if (signal?.aborted || stopped) return { ok: false, reason: 'acquire cancelled' };
      const existingCpu = cpuLeaseFor(jobId);
          if (existingCpu) return { ok: false, reason: `job is already running on CPU (lease ${existingCpu.id}); release it before requesting the GPU`, code: 'cpu_lease', leaseId: existingCpu.id };
          // A waiting request for the same job is queued behind the current holder and granted when it
          // is released; a non-blocking request for a job that already holds the GPU is busy immediately.

      if (!wait) {
        const gpuPlacement = placementFor(jobId);
        const idleAndEmpty = !lease && waitQueue.size === 0;
        const gpuJob = Number(job.fullGpuMiB) > 0;
        if (idleAndEmpty && gpuJob) {
          // Nothing queued: fall through and reserve for this request, even though the
          // plan still shows it idle (the lease below is what activates it).
        } else {
          if (cpuAllowed) {
            const got = await grantCpuLease({
              jobId, holder, queuedAt: startedAt, reason: idleAndEmpty ? 'GPU cannot fit the model' : 'GPU busy',
              source: explicitFallback ? 'fallback' : 'auto', modelId: resolvedModelId,
            });
            if (got.ok) return got;
            if (got.code === 'cpu_memory' || got.code === 'cpu_unavailable') return { ok: false, reason: got.reason, code: got.code };
          }
          return {
            ok: false,
            reason: idleAndEmpty ? `cannot fit GPU: ${gpuPlacement.reason}` : busyReason(),
            holder: lease?.holder,
            since: lease?.requestedAt,
          };
        }
      }

      const boost = boosts.get(`${jobId}|${holder}`);
      const visitKey = `${jobId}|${holder}`;
      const visit = returns === true ? returning.get(visitKey) || { jobId, holder, waitingSince: null } : null;
      if (visit) {
        if (visit.waitingSince === null || startedAt - visit.seenAt > RETURN_KEEP_MS) visit.waitingSince = startedAt;
        visit.seenAt = startedAt;
        returning.set(visitKey, visit);
      }
      if (boost && startedAt - boost.seenAt > boostKeep(visitKey)) boosts.delete(`${jobId}|${holder}`);
      const cancelledResult = { ok: false, reason: 'cancelled from the GPU page', code: 'cancelled' };
      const entry = waitQueue.enqueue({
        pinnedAt: boosts.get(`${jobId}|${holder}`)?.at ?? null,
        jobId, holder, priority: jobPriority(jobId),
        modelId: resolvedModelId, modelPriority: resolvedModelPriority,
        cpuCapable: Boolean(job.cpuCapable && cpuAllowed), cpuMiB: job.cpuMiB,
        timeoutMs,
        queuedAt: startedAt, fallback: cpuAllowed,
        fallbackAfterMs: cpuAllowed ? fallbackAfterMs : 0,
      });
      let mine;
      try {
        for (;;) {
          if (entry.cancelled) return cancelledResult;
          if (signal?.aborted || stopped) return { ok: false, reason: 'acquire cancelled' };
          if (!jobWorkload(jobId)) return { ok: false, reason: `unknown job: ${jobId}` };
          const now = clock.now();
          if (now >= deadline) {
            if (cpuAllowed && (!explicitFallback || now - startedAt >= fallbackAfterMs)) return grantCpuLease({ jobId, holder, queuedAt: startedAt, reason: `timed out after ${Math.round(timeoutMs / 1000)} s`, source: explicitFallback ? 'fallback' : 'auto', modelId: resolvedModelId });
            return { ok: false, reason: timeoutReason() };
          }
          const existing = cpuLeaseFor(jobId);
          if (existing) {
            if (existing.requestedAt >= startedAt) {
              return {
                ok: true, leaseId: existing.id, fallback: 'cpu', placement: 'cpu',
                jobId, holder, waitedMs: Math.max(0, now - startedAt),
                reason: existing.fallbackReason || 'CPU admission', lease: existing,
              };
            }
            return { ok: false, reason: `job is already running on CPU (lease ${existing.id})`, code: 'cpu_lease', leaseId: existing.id };
          }
          const p = placementFor(jobId);
          const gpuUnavailable = Boolean(lease || quarantine || hasRetirements() || p.mode !== 'gpu');
          if (explicitFallback && now - startedAt >= fallbackAfterMs && gpuUnavailable) {
            const reason = lease
              ? `GPU busy with ${lease.holder}`
              : quarantine || hasRetirements()
                ? 'GPU unavailable (quarantine or retirement)'
                : `cannot fit on GPU: ${p.reason}`;
            const cpu = await attemptCpuFallback(reason);
            if (cpu) return cpu;
            if (entry.cancelled) return cancelledResult;
          }
          if (waitQueue.next(now) !== entry) { await clock.sleep(pollMs); continue; } // GPU queue remains priority ordered
          if (lease || quarantine || hasRetirements()) { await clock.sleep(pollMs); continue; }
          if (p.mode !== 'gpu') {
            if (explicitFallback) { await clock.sleep(pollMs); continue; }
            // No fallback: reserve and let the grant loop fail fast (or grant if memory frees mid-refresh).
          }
          mine = { id: randomUUID(), jobId, holder, state: 'acquiring', requestedAt: now, lastHeartbeat: now, canYield: canYield === true, ...(bootId ? { bootId } : {}) };
          lease = mine; // Reserve synchronously before any asynchronous observation.
          router.setGpuAdmission?.(false);
          break;
        }
      } finally {
        waitQueue.remove(entry.id);
        const kept = boosts.get(boostKey(entry));
        if (kept && (mine || entry.cancelled)) boosts.delete(boostKey(entry));
        else if (kept) kept.seenAt = clock.now();
        if (visit) visit.seenAt = clock.now();
        if (!lease && waitQueue.size === 0 && !stopped) { if (!quarantine && !hasRetirements()) router.setGpuAdmission?.(true); replan({ force: true }); }
      }

      const releaseReservation = () => {
        if (lease === mine) {
          lease = null;
          if (!quarantine && !hasRetirements() && waitQueue.size === 0) router.setGpuAdmission?.(true);
          replan({ force: true });
        }
      };
      const rollback = (reason) => {
        if (lease === mine) releaseReservation();
        log('warn', 'lease', `${job.name} could not get the GPU: ${reason}`, { workload: jobId });
        if (waitQueue.size === 0) replan({ force: true });
        return { ok: false, reason };
      };
      // Bound observations individually so an abandoned continuation cannot grant a lease.
      const boundedRefresh = () => new Promise((resolve, reject) => {
        let done = false;
        const finish = (fn, value) => {
          if (done) return;
          done = true;
          clock.clearTimeout(timer);
          signal?.removeEventListener('abort', abort);
          fn(value);
        };
        const abort = () => finish(reject, new Error('acquire cancelled'));
        const timer = clock.setTimeout(() => finish(reject, new Error('timed out waiting for the lease')), Math.max(0, deadline - clock.now()));
        signal?.addEventListener('abort', abort, { once: true });
        if (signal?.aborted || stopped) return abort();
        refresh().then((value) => finish(resolve, value), (err) => finish(reject, err));
      });
      const refreshOrFallback = async () => {
        try {
          await boundedRefresh();
        } catch (err) {
          if (explicitFallback && lease === mine) {
            releaseReservation();
            return grantCpuLease({ jobId, holder, queuedAt: startedAt, reason: `GPU observation failed: ${err.message}` });
          }
          throw err;
        }
      };
      try {
        await refreshOrFallback();
        if (lease !== mine || signal?.aborted || stopped) return rollback('acquire cancelled');
        if (clock.now() >= deadline) {
                    if (explicitFallback) { releaseReservation(); return grantCpuLease({ jobId, holder, queuedAt: startedAt, reason: `timed out after ${Math.round(timeoutMs / 1000)} s` }); }
                    return rollback(timeoutReason());
                  }
        // Temporarily exclude our reservation when measuring external VRAM.
        lease = null;
        computePlan();
        lease = mine;
        log('info', 'lease', `${job.name} asked for the GPU (${holder}).`, { workload: jobId });
        replan({ force: true });

        for (;;) {
          if (lease !== mine) return { ok: false, reason: 'lease was released while waiting' };
          await refreshOrFallback();
          if (lease !== mine || signal?.aborted || stopped) return rollback('acquire cancelled');
          if (clock.now() >= deadline) {
            if (explicitFallback) { releaseReservation(); return grantCpuLease({ jobId, holder, queuedAt: startedAt, reason: `timed out after ${Math.round(timeoutMs / 1000)} s` }); }
            const blockers = [...rt.values()].filter((r) => r.pending).map((r) => r.pending.blockedReason);
            if (quarantine) blockers.push(`GPU quarantined (${quarantine.model}: ${quarantine.reason})`);
            const snap = obs.probe;
            const have = snap.ok ? `${snap.freeMiB} MiB free` : `GPU probe unavailable: ${snap.error}`;
            return rollback(`timed out after ${Math.round(timeoutMs / 1000)} s waiting for ${job.fullGpuMiB} MiB of GPU memory (${have}${blockers.length ? `; ${blockers.join('; ')}` : ''})`);
          }
          if (quarantine) {
            // Fail closed: never activate a lease while a load may still be allocating. If the GPU
            // verifies clear (for example the load finished and the model is resident), continue.
            const ok = await verifyQuarantine().catch(() => false);
            if (!ok) { if (explicitFallback && clock.now() - startedAt >= fallbackAfterMs) { releaseReservation(); return grantCpuLease({ jobId, holder, queuedAt: startedAt, reason: 'GPU quarantined' }); } await clock.sleep(pollMs); continue; }
          }
          if (hasRetirements()) {
            if (explicitFallback && clock.now() - startedAt >= fallbackAfterMs) { releaseReservation(); return grantCpuLease({ jobId, holder, queuedAt: startedAt, reason: 'GPU retirement pending' }); }
            await clock.sleep(pollMs); continue;
          }
          if (!jobWorkload(jobId)) return rollback(`unknown job: ${jobId}`);
          const p = placementFor(jobId);
          if (p.mode !== 'gpu') {
            if (explicitFallback) { releaseReservation(); return grantCpuLease({ jobId, holder, queuedAt: startedAt, reason: `cannot fit: ${p.reason}` }); }
            return rollback(`cannot fit: ${p.reason}`);
          }
          // A plan is not a handoff: wait for all placement workers and verify the
          // observed GPU copies match it before taking a new physical memory reading.
          const placementsQuiescent = () => (obs?.ps?.gpu !== null || refused(obs.errors.gpu)) && ordered().filter(w => w.kind === 'ollama').every(w => {
            const target = placementFor(w.id);
            if (!target || R(w.id).worker) return false;
            const ev = evaluate(w, target);
            // A lease prevents starting a newly planned GPU load; an absent model
            // is fine, but a resident copy scheduled for removal is not.
            // With no route yet the router already sends this model to the CPU instance.
            return ev.leave.length === 0 && (ev.route !== 'cpu' || (router.getPlan(w.tag)?.route ?? 'cpu') === 'cpu');
          });
          if (!placementsQuiescent()) { await clock.sleep(pollMs); continue; }
          // A coalesced refresh may have started before quiescence; the second starts
          // after the first completes. The readings remain snapshots, not a GPU lock.
          await refreshOrFallback();
          if (lease !== mine || signal?.aborted || stopped) return rollback('acquire cancelled');
          if (clock.now() >= deadline) {
            if (explicitFallback) { releaseReservation(); return grantCpuLease({ jobId, holder, queuedAt: startedAt, reason: `timed out after ${Math.round(timeoutMs / 1000)} s` }); }
            return rollback('timed out waiting for the lease');
          }
          const snap = obs.probe;
          if (placementsQuiescent() && !quarantine && activeLoads().length === 0 && !router.getState().inflight.gpu && snap.ok && snap.freeMiB >= job.fullGpuMiB) {
            mine.state = 'active';
            mine.activeAt = clock.now();
            if (visit) visit.waitingSince = null;
            mine.lastHeartbeat = clock.now();
            state.activeLease = { ...mine };
            try { await saveNow(state); } catch (err) {
              // The write may have reached disk even when it reported failure. Keep the reservation.
              log('error', 'lease', `Could not durably record the lease: ${err.message}`);
              return { ok: false, reason: 'lease persistence failed; GPU remains reserved' };
            }
            if (stopped || signal?.aborted || lease !== mine || clock.now() >= deadline) return { ok: false, reason: 'acquire cancelled or timed out; GPU remains reserved' };
            log('info', 'lease', `${job.name} has the GPU (${snap.freeMiB} MiB free).`, { workload: jobId });
            return { ok: true, leaseId: mine.id, placement: 'gpu' };
          }
          await clock.sleep(pollMs);
        }
      } catch (err) {
        if (explicitFallback && lease === mine) {
          releaseReservation();
          return grantCpuLease({ jobId, holder, queuedAt: startedAt, reason: `GPU acquisition failed: ${err.message}` });
        }
        return rollback(err.message);
      }
  }

  async function releaseLease({ leaseId, completed = false } = {}) {
    if (!lease || lease.id !== leaseId) {
      const cpu = Object.values(state.cpuLeases || {}).find((l) => l.id === leaseId);
      if (cpu) {
        const next = structuredClone(state);
        delete next.cpuLeases[cpu.jobId];
        try { await saveSnapshot(next); } catch (err) {
          return { ok: false, reason: `could not persist CPU lease release: ${err.message}` };
        }
        delete state.cpuLeases[cpu.jobId];
        log('info', 'lease', `${jobWorkload(cpu.jobId)?.name || cpu.jobId} released its CPU lease; it can request the GPU again.`, { leaseId });
        replan({ force: true });
        return { ok: true };
      }
      return { ok: false, reason: 'unknown or expired lease', code: 'unknown_lease' };
    }
    if (lease.state !== 'active') return { ok: false, reason: 'lease is not active' };
    if (lease.releasing) return { ok: false, reason: 'lease release is already in progress' };
    lease.releasing = true;
    const job = jobWorkload(lease.jobId);
    const next = structuredClone(state);
    next.activeLease = null;
    try { await saveSnapshot(next); } catch (err) {
      lease.releasing = false;
      return { ok: false, reason: `could not persist release: ${err.message}` };
    }
    state.activeLease = null;
    if (completed === true && !lease.yieldRequestedAt) progress.finish(lease, clock.now());
    log('info', 'lease', `${job?.name || 'Job'} released the GPU; restoring the other placements.`, { workload: lease.jobId });
    const visit = returning.get(boostKey(lease));
    if (visit) { visit.seenAt = clock.now(); visit.waitingSince = visit.seenAt; }
    lease = null;
    if (!stopped && !quarantine && !hasRetirements() && waitQueue.size === 0) router.setGpuAdmission?.(true);
    // The reading taken while the job ran still counts its memory as "external"; re-plan from a fresh one.
    try { await refresh(); } catch (err) {
      if (stopped) return { ok: true }; // the release is saved; there is nothing left to re-plan
      throw err;
    }
    if (waitQueue.size === 0) replan({ force: true });
    return { ok: true };
  }

  async function heartbeatLease({ leaseId, progress: report } = {}) {
    if (lease && lease.id === leaseId) {
      lease.lastHeartbeat = clock.now();
      if (report !== undefined) progress.update(lease, report, clock.now());
      return { ok: true, expiresInSec: state.settings.leaseTtlSec, ...(lease.yieldRequestedAt ? { yield: true } : {}) };
    }
    const cpu = Object.values(state.cpuLeases || {}).find((l) => l.id === leaseId);
    if (cpu) {
      cpu.lastHeartbeat = clock.now(); // in-memory liveness; a restart restarts the clock
      return { ok: true, expiresInSec: state.settings.leaseTtlSec };
    }
    return { ok: false, reason: 'unknown or expired lease', code: 'unknown_lease' };
  }

  // ---- operator queue controls (GPU page) ------------------------------------------------------
  // The manager never kills a job and never takes a lease from a live one: it does not own those processes, and
  // pretending the memory is free would crash the next job. "Stop" asks the holder, through its next
  // heartbeat, to finish up and release; the next job starts only after the normal memory checks.

  // queuedAt guards against a stale page: ids restart with the manager.
  function queuedEntry({ id, queuedAt } = {}) {
    const entry = waitQueue.get(id);
    if (!entry || entry.queuedAt !== queuedAt) throw new ApiError(404, 'That job is no longer waiting.');
    return entry;
  }

  function pin(entry) {
    pinSeq = Math.max(pinSeq + 1, clock.now());
    entry.pinnedAt = pinSeq;
    boosts.set(boostKey(entry), { at: pinSeq, seenAt: clock.now() });
  }

  async function runNext(ref) {
    const entry = queuedEntry(ref);
    pin(entry);
    log('info', 'queue', `${wlName(entry.jobId)} will run next (chosen on the GPU page).`, { workload: entry.jobId });
    return { ok: true };
  }

  // Same choice for a job that has stepped out of line: it goes first when it asks again.
  async function runNextReturning({ jobId, holder } = {}) {
    const visit = restingJobs().find((v) => v.jobId === jobId && v.holder === holder);
    if (!visit) throw new ApiError(404, 'That job has changed. Check the page and try again.');
    const inLine = [...waitQueue.entries.values()].find((e) => e.jobId === jobId && e.holder === holder);
    if (inLine) return runNext(inLine);
    pinSeq = Math.max(pinSeq + 1, clock.now());
    boosts.set(boostKey(visit), { at: pinSeq, seenAt: clock.now() });
    log('info', 'queue', `${wlName(jobId)} will go first when it is back in line (chosen on the GPU page).`, { workload: jobId });
    return { ok: true };
  }

  function restingJobs() {
    const now = clock.now();
    const present = new Set([...waitQueue.entries.values()].map(boostKey));
    if (lease) present.add(boostKey(lease));
    const out = [];
    for (const [key, v] of returning) {
      if (present.has(key)) continue;
      if (now - v.seenAt > RETURN_KEEP_MS || !jobWorkload(v.jobId)) { returning.delete(key); continue; }
      out.push({ jobId: v.jobId, holder: v.holder, waitedMs: now - (v.waitingSince ?? v.seenAt), seenAt: v.seenAt, pinned: boosts.has(key) });
    }
    return out;
  }

  async function cancelQueued(ref) {
    const entry = queuedEntry(ref);
    entry.cancelled = true;
    waitQueue.remove(entry.id);
    boosts.delete(boostKey(entry));
    log('info', 'queue', `${wlName(entry.jobId)} was removed from the queue (chosen on the GPU page).`, { workload: entry.jobId });
    return { ok: true };
  }

  function stoppableLease(leaseId) {
    if (!lease || lease.id !== leaseId) throw new ApiError(409, 'The running job has changed. Check the page and try again.');
    if (lease.state !== 'active') throw new ApiError(409, 'That job is still starting. Try again in a moment.');
    if (!lease.canYield) throw new ApiError(409, 'This job cannot be stopped safely from here. Use Run next instead.');
    return lease;
  }

  async function stopLease({ leaseId } = {}) {
    const current = stoppableLease(leaseId);
    if (!current.yieldRequestedAt) {
      current.yieldRequestedAt = clock.now();
      log('info', 'lease', `Asked ${wlName(current.jobId)} to stop and give up the GPU (chosen on the GPU page).`, { workload: current.jobId });
    }
    return { ok: true };
  }

  async function switchTo({ leaseId, ...ref } = {}) {
    const entry = queuedEntry(ref);
    stoppableLease(leaseId); // check both before changing either
    pin(entry);
    await stopLease({ leaseId });
    log('info', 'queue', `${wlName(entry.jobId)} takes over when it stops.`, { workload: entry.jobId });
    return { ok: true };
  }

  // A missed heartbeat alone is not proof that a job stopped using the GPU. The lease is given up only
  // when the holder has also been silent for leaseTtlSec and its memory is observably gone. Until then
  // it stays, and the page says the job stopped checking in.
  async function expireLeases() {
    if (stopped) return;
    const ttlMs = state.settings.leaseTtlSec * 1000;
    const silent = (l) => clock.now() - Math.max(l.lastHeartbeat, bootAt) > ttlMs; // a restart gives holders a full TTL to return
    for (const cpu of Object.values(state.cpuLeases || {})) {
      if (!silent(cpu)) continue;
      log('warn', 'lease', `${wlName(cpu.jobId)} (${cpu.holder}) stopped checking in; its CPU lease expired.`, { workload: cpu.jobId });
      await releaseLease({ leaseId: cpu.id });
    }
    const held = lease;
    if (!held || held.state !== 'active' || held.releasing || !silent(held)) return;
    const snap = obs?.probe;
    const need = Number(jobWorkload(held.jobId)?.fullGpuMiB) || 0;
    const outside = snap?.ok ? snap.usedMiB - managedGpuMiB() : Infinity;
    const memoryGone = snap?.ok && (snap.freeMiB >= need || outside <= cachedExternalMiB + EXPIRY_SLACK_MIB);
    if (!memoryGone) {
      if (!held.expiryHeldLogged) log('warn', 'lease', `${wlName(held.jobId)} (${held.holder}) stopped checking in, but its GPU memory is still in use. Keeping its lease.`, { workload: held.jobId });
      held.expiryHeldLogged = true;
      return;
    }
    log('warn', 'lease', `${wlName(held.jobId)} (${held.holder}) stopped checking in and its GPU memory is free; the lease expired.`, { workload: held.jobId });
    await releaseLease({ leaseId: held.id });
  }

  // Nothing survives a reboot, so leases and quarantines recorded before one are certainly over.
  async function dropPreRebootRecords() {
    const old = (r) => Boolean(bootId && r?.bootId && r.bootId !== bootId);
    const next = structuredClone(state);
    const dropped = [];
    if (old(next.activeLease)) { dropped.push(`the GPU lease of ${wlName(next.activeLease.jobId)}`); next.activeLease = null; }
    for (const [id, l] of Object.entries(next.cpuLeases)) if (old(l)) { dropped.push(`the CPU lease of ${wlName(id)}`); delete next.cpuLeases[id]; }
    if (old(next.gpuQuarantine)) { dropped.push(`the GPU quarantine for ${next.gpuQuarantine.model}`); next.gpuQuarantine = null; }
    if (!dropped.length) return;
    await saveNow(next);
    log('warn', 'lease', `The computer restarted; cleared ${dropped.join(', ')}.`);
  }

  // ---- reconcile loop ------------------------------------------------------------------------

  async function reconcile() {
    await refresh();
    if (quarantine) await verifyQuarantine().catch(() => {});
    await expireLeases();
    replan();
    for (const entry of retiring.values()) if (!entry.running) retire(entry.w);
    for (const w of ordered()) {
      if (w.kind !== 'ollama') continue;
      const r = R(w.id);
      if (r.worker) continue;
      const target = placementFor(w.id);
      if (!target || evaluate(w, target).settled) continue;
      if (clock.now() < r.nextAttemptAt) continue;
      if (!r.pending && r.lastMessage?.startsWith('ok:')) {
        log('warn', 'drift', `${w.name} drifted: it should be on ${labelOf(target)} but is on ${describe(classify(w))}. Correcting.`, { workload: w.id });
        r.lastMessage = null;
      }
      kick(w.id);
    }
  }

  function scheduleReconcile() {
    if (stopped) return;
    reconcileTimer = clock.setTimeout(async () => {
      try { await reconcile(); } catch (err) { log('error', 'reconcile', `Reconcile failed: ${err.message}`); }
      scheduleReconcile();
    }, reconcileMs);
  }

  // ---- configuration changes -----------------------------------------------------------------

  async function setOrder(ids) {
    if (!Array.isArray(ids)) throw new ApiError(400, 'order must be an array of workload ids');
    const current = state.order;
    const ok = ids.length === current.length && new Set(ids).size === ids.length && ids.every((id) => current.includes(id));
    if (!ok) throw new ApiError(400, 'order must be a permutation of the workload ids');
    await persist({ ...structuredClone(state), order: [...ids] });
    log('info', 'order', `Priority order changed: ${ids.map(wlName).join(' > ')}.`);
    replan();
    return { ok: true, order: [...ids] };
  }

  async function setSettings(patch) {
    if (!patch || typeof patch !== 'object' || Array.isArray(patch)) throw new ApiError(400, 'settings must be an object');
    const { reserveWhenIdle, ...rest } = patch;
    const next = structuredClone(state);
    next.settings = { ...next.settings, ...rest };
    const verdict = validateSettings(next.settings);
    if (!verdict.ok) throw new ApiError(400, verdict.errors.join('; '));
    if (reserveWhenIdle !== undefined) {
      if (!reserveWhenIdle || typeof reserveWhenIdle !== 'object' || Array.isArray(reserveWhenIdle)) throw new ApiError(400, 'reserveWhenIdle must be an object of job ids to booleans');
      for (const [id, value] of Object.entries(reserveWhenIdle)) {
        if (next.workloads[id]?.kind !== 'job') throw new ApiError(400, `reserveWhenIdle applies to jobs only (${id})`);
        if (typeof value !== 'boolean') throw new ApiError(400, `reserveWhenIdle.${id} must be a boolean`);
        next.workloads[id].reserveWhenIdle = value;
      }
    }
    await persist(next);
    log('info', 'settings', 'Settings changed.');
    replan();
    return { ok: true, settings: { ...state.settings } };
  }

  async function addWorkload(def) {
    if (!def || typeof def !== 'object' || Array.isArray(def)) throw new ApiError(400, 'workload must be an object');
    if (def.kind !== undefined && def.kind !== 'ollama' && def.kind !== 'job') throw new ApiError(400, "workload kind must be 'ollama' or 'job'");
    if (def.builtin !== undefined) throw new ApiError(400, 'builtin cannot be set');
    const candidate = { ...def, kind: def.kind ?? 'ollama' };
    const verdict = validateWorkloadDef(candidate);
    if (!verdict.ok) throw new ApiError(400, verdict.errors.join('; '));
    if (state.workloads[candidate.id]) throw new ApiError(409, `a workload with id ${candidate.id} already exists`);
    if ([...retiring.values()].some(({ w }) => w.id === candidate.id || (candidate.kind === 'ollama' && w.kind === 'ollama' && norm(w.tag) === norm(candidate.tag))) || Object.values(state.retirements || {}).some(w => w.id === candidate.id || (candidate.kind === 'ollama' && norm(w.tag) === norm(candidate.tag)))) throw new ApiError(409, 'workload is still retiring');
    if (candidate.kind === 'ollama') {
      if (ordered().some((w) => w.kind === 'ollama' && norm(w.tag) === norm(candidate.tag))) throw new ApiError(409, `a workload for ${candidate.tag} already exists`);
      if (candidate.allowPartial && !candidate.layers) throw new ApiError(400, 'layers are required for partial offload');
      let tags;
      try {
        tags = await ollama.tags('cpu');
      } catch (err) {
        throw new ApiError(503, `cannot list Ollama models: ${err.message}`);
      }
      if (!tags.some((t) => norm(t) === norm(candidate.tag))) throw new ApiError(400, `tag ${candidate.tag} not found in Ollama`);
    }
    const next = structuredClone(state);
    next.workloads[candidate.id] = candidate;
    // Jobs sit with the other jobs (before the first Ollama model) so a new job never outranks nothing/falls below LFM3 by accident.
    if (candidate.kind === 'job') {
      const firstOllama = next.order.findIndex((o) => next.workloads[o]?.kind === 'ollama');
      next.order.splice(firstOllama === -1 ? next.order.length : firstOllama, 0, candidate.id);
    } else {
      next.order.push(candidate.id);
    }
    await persist(next);
    log('info', 'workload', `Added ${candidate.name} (${candidate.kind === 'ollama' ? candidate.tag : 'job'}) at priority ${next.order.indexOf(candidate.id) + 1}.`, { workload: candidate.id });
    replan();
    return { ok: true, workload: candidate };
  }

  async function removeWorkload(id) {
    const w = state.workloads[id];
    if (!w) throw new ApiError(404, `unknown workload: ${id}`);
    if (w.builtin) throw new ApiError(403, 'built-in workloads cannot be removed');
    if (lease?.jobId === id || state.cpuLeases?.[id]) throw new ApiError(409, 'cannot remove a workload with an active lease');
    const r = rt.get(id);
    if (r) { r.retired = true; r.wake?.(); }
    const next = structuredClone(state);
    delete next.workloads[id];
    next.order = next.order.filter((x) => x !== id);
    if (w.kind === 'ollama') {
      next.retirements ||= {};
      next.retirements[id] = w;
      router.setGpuAdmission?.(false);
    }
    await persist(next);
    if (r?.retryHandle) clock.clearTimeout(r.retryHandle);
    log('info', 'workload', `Removed ${w.name}.`, { workload: id });
    replan();
    if (w.kind === 'ollama') retire(w);
    return { ok: true };
  }

  async function updateWorkload(id, patch) {
    const w = state.workloads[id];
    if (!w) throw new ApiError(404, `unknown workload: ${id}`);
    if (!patch || typeof patch !== 'object' || Array.isArray(patch)) throw new ApiError(400, 'patch must be an object');
    for (const key of Object.keys(patch)) {
      if (['id', 'tag', 'kind', 'builtin'].includes(key)) throw new ApiError(400, `${key} cannot be changed`);
      if (!EDITABLE_FIELDS.has(key)) throw new ApiError(400, `unknown field: ${key}`);
    }
    const merged = { ...w, ...patch };
    const verdict = validateWorkloadDef(merged);
    if (!verdict.ok) throw new ApiError(400, verdict.errors.join('; '));
    if (merged.kind === 'ollama' && merged.allowPartial && !merged.layers) throw new ApiError(400, 'layers are required for partial offload');
    const next = structuredClone(state);
    next.workloads[id] = merged;
    await persist(next);
    log('info', 'workload', `Updated ${merged.name}.`, { workload: id });
    replan();
    return { ok: true, workload: merged };
  }

  // Installed model tags (for the add-model form): from the CPU instance, which is always on.
  async function listModels() {
    try {
      return await ollama.tags('cpu');
    } catch (err) {
      throw new ApiError(503, `cannot list Ollama models: ${err.message}`);
    }
  }

  async function apply({ force = true } = {}) {
    await refresh();
    await expireLeases();
    replan({ force });
    return { ok: true };
  }

  // ---- status --------------------------------------------------------------------------------

  async function cpuStatus() {
    if (!cpuMemory) return null;
    const snap = await cpuMemory.snapshot();
    if (!snap.ok) return { ok: false, error: snap.error };
    const reserved = state.settings.cpuReserveMiB ?? 0;
    const inUse = activeCpuMiB();
    return {
      ok: true,
      totalMiB: snap.totalMiB,
      availableMiB: snap.availableMiB,
      reservedMiB: reserved,
      inUseMiB: inUse,
      headroomMiB: Math.max(0, snap.availableMiB - reserved - inUse),
    };
  }

  async function status() {
    // A monitoring view must not show a backend as up for seconds after it died: always take a fresh
    // reading (concurrent callers share one in-flight refresh, so polling clients cost one probe).
    await refresh();
    const statusPlan = buildPlanSnapshot();
    const routerState = router.getState();
    const probeSnap = obs?.probe;
    const workloads = ordered().map((w, index) => {
      const planned = statusPlan.placements.find((p) => p.id === w.id) || { mode: 'idle', gpuMiB: 0, gpuLayers: 0, reason: '' };
      const r = R(w.id);
      let actual;
      let cpuLease = null;
      if (w.kind === 'job') {
        const holding = lease && lease.jobId === w.id && lease.state === 'active';
        cpuLease = state.cpuLeases?.[w.id] || null;
        actual = holding ? { mode: 'gpu', gpuMiB: w.fullGpuMiB, gpuLayers: null } : cpuLease ? { mode: 'cpu', gpuMiB: 0, gpuLayers: 0 } : { mode: 'idle', gpuMiB: 0, gpuLayers: 0 };
      } else {
        actual = classify(w);
      }
      const routed = w.kind === 'ollama' ? routeOf(w) : null;
      const lastFailover = [...routerState.failovers].reverse().find((f) => w.tag && norm(f.model) === norm(w.tag)) || null;
      const byModel = w.tag ? routerState.byModel[w.tag] || { gpu: 0, cpu: 0 } : { gpu: 0, cpu: 0 };
      return {
        ...w,
        priority: index + 1,
        planned: { mode: planned.mode, gpuMiB: planned.gpuMiB, gpuLayers: planned.gpuLayers, reason: planned.reason },
        actual,
        routed,
        inflight: byModel,
        pending: r.pending ? { ...r.pending } : null,
        cpuLease: cpuLease ? { id: cpuLease.id, requestedAt: cpuLease.requestedAt, lastHeartbeat: cpuLease.lastHeartbeat, fallbackReason: cpuLease.fallbackReason, cpuMiB: cpuLease.cpuMiB ?? null, modelId: cpuLease.modelId ?? null, source: cpuLease.source ?? null } : null,
        lastFailover,
        matches: w.kind === 'ollama' ? actual.mode === planned.mode && (planned.mode !== 'partial' || actual.gpuLayers === planned.gpuLayers) : true,
      };
    });
    return {
      now: clock.now(),
      settings: { ...state.settings },
      vram: {
        ok: Boolean(probeSnap?.ok),
        error: probeSnap?.ok ? null : probeSnap?.error || 'not measured yet',
        totalMiB: statusPlan.gpuTotalMiB,
        usedMiB: probeSnap?.ok ? probeSnap.usedMiB : null,
        freeMiB: probeSnap?.ok ? probeSnap.freeMiB : null,
        externalMiB: physicalExternalMiB(),
        schedulingExternalMiB: statusPlan.externalMiB,
        managedMiB: managedGpuMiB(),
        reservedMiB: state.settings.reservedMiB,
        budgetMiB: statusPlan.budgetMiB,
        plannedFreeMiB: statusPlan.freeMiB,
      },
      cpu: await cpuStatus(),
      workloads,
      pending: workloads.filter((w) => w.pending).map((w) => ({ id: w.id, name: w.name, ...w.pending })),
      router: { inflight: routerState.inflight, byModel: routerState.byModel, totals: routerState.totals, failovers: routerState.failovers },
      lease: lease ? { id: lease.id, jobId: lease.jobId, holder: lease.holder, state: lease.state, mode: 'gpu', placement: 'gpu', requestedAt: lease.requestedAt, activeAt: lease.activeAt ?? null, lastHeartbeat: lease.lastHeartbeat, canYield: Boolean(lease.canYield), yieldRequestedAt: lease.yieldRequestedAt ?? null, progress: progress.view(lease, clock.now(), bootAt) } : null,
      queue: waitQueue.snapshot(clock.now())
        .slice()
        .sort((a, b) => Number(b.head) - Number(a.head) || a.position - b.position)
        .map((e) => ({ ...e, priority: e.priority + 1, totalWaitedMs: clock.now() - (returning.get(boostKey(e))?.waitingSince ?? e.queuedAt) })),
      resting: restingJobs(),
      queueDepth: waitQueue.size,
      cpuLeases: Object.values(state.cpuLeases || {}).map((l) => ({ id: l.id, jobId: l.jobId, holder: l.holder, mode: 'cpu', requestedAt: l.requestedAt, lastHeartbeat: l.lastHeartbeat, fallbackReason: l.fallbackReason, cpuMiB: l.cpuMiB ?? null, modelId: l.modelId ?? null, source: l.source ?? null })),
      quarantine: quarantine ? { ...quarantine } : null,
      gpuLoads: activeLoads().map((l) => ({ model: l.model, startedAt: l.startedAt, elapsedMs: clock.now() - l.startedAt })),
      backends: {
        gpu: { up: obs?.ps.gpu != null, error: obs?.errors.gpu || null },
        cpu: { up: obs?.ps.cpu != null, error: obs?.errors.cpu || null },
      },
      events: events.slice(-MAX_EVENTS),
    };
  }

  // ---- lifecycle -----------------------------------------------------------------------------

  async function start() {
    stopped = false;
    shutdown = new AbortController();
    const loaded = await store.load();
    if (loaded.recovered) throw new Error(`saved state is corrupt; refusing GPU management: ${loaded.reason}`);
    await store.initialize(loaded.state, { fresh: loaded.fresh });
    state = loaded.state;
    state.retirements ||= {};
    state.cpuLeases ||= {};
    bootAt = clock.now();
    await dropPreRebootRecords();
    await progress.load();
    lease = state.activeLease ? { ...state.activeLease } : null;
    if (lease || hasRetirements()) router.setGpuAdmission?.(false);
    if (loaded.migrated) {
      await store.save(state);
      log('info', 'state', 'Added the new built-in workloads to the saved state.');
    }
    if (loaded.recovered) log('warn', 'state', `The saved state could not be read (${loaded.reason}); using defaults. A copy was kept as state.json.bad.`);
    const savedQuarantine = state.gpuQuarantine;
    quarantine = savedQuarantine && typeof savedQuarantine === 'object' && typeof savedQuarantine.model === 'string' ? savedQuarantine : null;
    if (quarantine) router.setGpuAdmission?.(false);
    if (savedQuarantine && !quarantine) {
      state.gpuQuarantine = null;
      log('warn', 'quarantine', 'Dropped a malformed GPU quarantine record from the saved state.');
    }
    if (quarantine) {
      quarantineLogged = false;
      log('warn', 'quarantine', `GPU quarantine restored from the previous run: ${quarantine.model} (${quarantine.reason}). GPU leases and loads stay blocked until /api/ps verifies the GPU is clear.`);
    }
    await refresh();
    for (const w of Object.values(state.retirements)) retire(w);
    replan({ force: true });
    if (quarantine) verifyQuarantine().catch(() => {});
    scheduleReconcile();
    scheduleCpuTick();
  }

  async function stop() {
    stopping = true;
    stopped = true;
    shutdown.abort();
    if (cpuTimer) clock.clearTimeout(cpuTimer);
    cpuTimer = null;
    // Abort every GPU load and prepare operation. Aborting the client does not prove Ollama stopped
    // allocating, so the quarantine below is persisted: a restart refuses leases until /api/ps proves
    // the GPU is clear instead of assuming the aborted load freed its memory.
    for (const op of [...ops.values()]) op.controller.abort(new Error('manager stopping'));
    for (const load of [...loads.values()]) if (!load.settled) load.controller.abort(new Error('manager stopping'));
    if (reconcileTimer) clock.clearTimeout(reconcileTimer);
    for (const r of rt.values()) if (r.retryHandle) clock.clearTimeout(r.retryHandle);
    // A load that already completed and whose model is observable is not a reason to keep the
    // GPU quarantined across a restart; only an unverified allocation may be persisted.
    if (quarantine) {
      try { await verifyQuarantine(); } catch (err) { log('warn', 'quarantine', `Could not re-verify the GPU quarantine on shutdown: ${err.message}`); }
    }
    if (quarantine) {
      state.gpuQuarantine = quarantine;
      await saveNow(state).catch((err) => log('error', 'quarantine', `Could not persist the GPU quarantine on shutdown: ${err.message}`));
    }
    await Promise.all([...pendingSaves]);
    let finishGrace = null;
    const grace = new Promise((resolve) => {
      const t = setTimeout(() => resolve(false), shutdownGraceMs);
      finishGrace = () => { clearTimeout(t); resolve(true); };
    });
    const idleDone = idle().then(() => finishGrace?.(), () => finishGrace?.());
    const drained = await Promise.race([idleDone, grace]);
    if (!drained) log('warn', 'shutdown', `Stopped with a worker still running after ${shutdownGraceMs} ms; the GPU is quarantined and no lease will be granted.`);
  }

  // Operator escape hatch for a persisted quarantine whose load can no longer be observed
  // (for example Ollama was restarted or stopped). Refuse while a load is still in flight: the
  // whole point is to never guess that memory was freed.
  async function clearQuarantine({ reason = 'operator requested' } = {}) {
    if (stopped) return { ok: false, reason: 'manager is stopped' };
    if (activeLoads().length > 0) return { ok: false, reason: 'a GPU model load is still in flight; let it settle before clearing the quarantine' };
    if (!quarantine) return { ok: false, reason: 'no GPU quarantine is active' };
    if (!await liftQuarantine(reason)) return { ok: false, reason: 'could not durably clear GPU quarantine' };
    return { ok: true, quarantine: null };
  }

  return {
    start, stop, idle, status, reconcile, apply, listModels,
    acquireLease, releaseLease, heartbeatLease, clearQuarantine,
    runNext, runNextReturning, cancelQueued, stopLease, switchTo,
    setOrder, setSettings, addWorkload, removeWorkload, updateWorkload,
    getState: () => structuredClone(state),
  };
}
