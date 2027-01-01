// Pure helpers for the GPU page: what to show and how to read the forms. No DOM, no network, so every
// decision is unit-tested in tests/gui-lib.test.mjs. app.js only draws what these return.

const finite = (n) => typeof n === 'number' && Number.isFinite(n);

export function fmtMiB(n) {
  return finite(n) ? `${n.toLocaleString('en-US')} MiB` : '—';
}

export function gpuAccountingNote(w) {
  const reported = w?.actual?.gpuMiB;
  const accounted = w?.actual?.accountedGpuMiB;
  if (!finite(reported) || !finite(accounted) || accounted <= reported) return null;
  return `Ollama reports ${fmtMiB(reported)}; full-process accounting estimate is ${fmtMiB(accounted)}.`;
}

// The VRAM bar: system (everything not managed here), then every workload that really holds GPU memory,
// then free. The parts are clamped so they can never add up to more than the card, even when readings disagree.
export function vramSegments(status) {
  const v = status?.vram;
  if (!v || !v.ok || !finite(v.totalMiB) || v.totalMiB <= 0) return [];
  const total = v.totalMiB;
  let remaining = total;
  const segments = [];
  const push = (kind, label, mib, id) => {
    segments.push({ kind, label, mib, id, pct: (mib / total) * 100 });
  };
  const system = Math.min(Math.max(0, v.externalMiB || 0), remaining);
  remaining -= system;
  if (system > 0) push('system', 'System', system);
  for (const w of status.workloads || []) {
    const accounted = finite(w.actual?.accountedGpuMiB) ? w.actual.accountedGpuMiB : (w.actual?.gpuMiB || 0);
    const held = Math.min(Math.max(0, accounted), remaining);
    if (held <= 0) continue;
    remaining -= held;
    push('workload', w.name, held, w.id);
  }
  push('free', 'Free', remaining);
  return segments;
}

export function durationText(ms) {
  if (!finite(ms) || ms < 0) return '—';
  const s = Math.floor(ms / 1000);
  if (s < 60) return `${s} s`;
  const m = Math.floor(s / 60);
  if (m < 60) return `${m} min ${s % 60} s`;
  return `${Math.floor(m / 60)} h ${m % 60} min`;
}

const about = (ms) => {
  const m = Math.round(ms / 60_000);
  if (m < 1) return 'less than a minute';
  return m < 60 ? `about ${m} min` : `about ${Math.floor(m / 60)} h ${m % 60} min`;
};

// The bar under the running job. pct is null when the job has not given a real count: the bar then
// only moves to show that it is working. It never shows an invented percentage.
export function progressView(lease) {
  if (!lease || lease.state !== 'active') return null;
  const p = lease.progress || {};
  const counted = finite(p.done) && finite(p.total) && p.total > 0;
  const text = [counted ? `${p.stage}: ${p.done} of ${p.total} done` : p.stage || 'Working'];
  if (p.batch) text.push(`item ${p.batch.at} of ${p.batch.of}`);
  if (finite(p.remainingMs)) text.push(`${about(p.remainingMs)} left`);
  let warning = '';
  if (p.trouble?.kind === 'silent') warning = `This job stopped checking in ${durationText(p.trouble.ms)} ago. It may have crashed.`;
  if (p.trouble?.kind === 'stuck') warning = `No progress for ${durationText(p.trouble.ms)}, much longer than usual. It may be stuck.`;
  return { pct: counted ? Math.round((p.done / p.total) * 100) : null, text: text.join(' · '), warning };
}

// What the "Running and waiting" section shows. Stopping is offered only for a job that said it can
// stop cleanly; everything else gets the reason instead of a button that would not work.
export function queueView(status) {
  const nameOf = (id) => (status?.workloads || []).find((w) => w.id === id)?.name || id;
  const l = status?.lease || null;
  const now = status?.now;
  let running = null;
  if (l) {
    const starting = l.state !== 'active';
    const stopping = Boolean(l.yieldRequestedAt);
    running = {
      id: l.id,
      name: nameOf(l.jobId),
      holder: l.holder,
      canStop: !starting && !stopping && Boolean(l.canYield),
      progress: progressView(l),
      detail: stopping ? `Stopping cleanly, asked ${durationText(now - l.yieldRequestedAt)} ago. It finishes its current step first.`
        : starting ? 'Getting the GPU ready.'
          : `Running for ${durationText(now - (l.activeAt ?? l.requestedAt))}.${l.canYield ? '' : ' This job can only finish on its own.'}`,
    };
  }
  const waiting = (status?.queue || []).filter((e) => !e.expired).map((e, i) => ({
    id: e.id,
    queuedAt: e.queuedAt,
    place: i + 1,
    name: nameOf(e.jobId),
    holder: e.holder,
    detail: `Waiting ${durationText(e.totalWaitedMs ?? e.waitedMs)}.${e.pinned ? ' You chose this to run next.' : ''}${i === 0 && finite(l?.progress?.remainingMs) ? ` Starts in ${about(l.progress.remainingMs)}.` : ''}`,
    canRunNext: !(i === 0 && e.pinned), // first in line can still be overtaken by a higher-priority job
    canSwitch: Boolean(running?.canStop),
    canCancel: true,
  }));
  // Background jobs between two tries: still waiting for their turn, just not standing in line this second.
  for (const e of status?.resting || []) {
    waiting.push({
      id: `resting:${e.jobId}|${e.holder}`,
      jobId: e.jobId,
      place: '·',
      name: nameOf(e.jobId),
      holder: e.holder,
      detail: `Waiting ${durationText(e.waitedMs)}. Doing other work for now, it gets back in line by itself.${e.pinned ? ' You chose this to run next.' : ''}`,
      resting: true,
      canRunNext: !e.pinned,
      canSwitch: false,
      canCancel: false,
    });
  }
  const q = status?.quarantine;
  const loading = (status?.gpuLoads || []).length > 0;
  const hold = q && !loading && !l ? `GPU jobs are on hold: ${q.model} failed to load and might still be using memory.` : null;
  return { running, waiting, hold };
}

export function placementBadge(w) {
  const a = w.actual || {};
  if (w.kind === 'job') {
    return a.mode === 'gpu' ? { text: 'GPU · RUNNING', tone: 'gpu' } : { text: 'IDLE', tone: 'idle' };
  }
  switch (a.mode) {
    case 'gpu': return { text: 'GPU', tone: 'gpu' };
    case 'cpu': return { text: 'CPU', tone: 'cpu' };
    case 'partial': return { text: `SPLIT ${a.gpuLayers}/${w.layers} layers on GPU`, tone: 'split' };
    case 'unloaded': return { text: 'NOT LOADED', tone: 'idle' };
    case 'idle': return { text: 'IDLE', tone: 'idle' };
    default: return { text: 'UNKNOWN', tone: 'warn' };
  }
}

function plannedLabel(p) {
  if (p?.mode === 'gpu') return 'GPU';
  if (p?.mode === 'cpu') return 'CPU';
  if (p?.mode === 'partial') return `SPLIT ${p.gpuLayers} layers on GPU`;
  return 'IDLE';
}

// Why the row differs from the plan, in plain words; null when actual matches planned.
export function rowNote(w) {
  // A running job cannot be preempted: when it has been outranked it finishes, then loses the GPU.
  if (w.kind === 'job' && w.actual?.mode === 'gpu' && w.planned?.mode !== 'gpu') {
    return `Finishing the current run. By priority it will not get the GPU again while higher-priority models need it. ${w.planned?.reason || ''}`.trim();
  }
  if (w.matches !== false) return null;
  let text = `Moving to ${plannedLabel(w.planned)}. ${w.planned?.reason || ''}`.trim();
  if (w.pending?.blockedReason) text += ` Waiting: ${String(w.pending.blockedReason).replace(/^blocked:\s*/i, '')}`;
  return text;
}

// New order after moving `id` one step (dir -1 = higher priority), or null when it cannot move.
export function moveInOrder(order, id, dir) {
  const i = order.indexOf(id);
  const j = i + dir;
  if (i < 0 || j < 0 || j >= order.length) return null;
  const next = [...order];
  [next[i], next[j]] = [next[j], next[i]];
  return next;
}

export function eventView(e) {
  const d = new Date(e.t);
  const p = (n) => String(n).padStart(2, '0');
  return {
    time: `${p(d.getHours())}:${p(d.getMinutes())}:${p(d.getSeconds())}`,
    text: String(e.message ?? ''),
    level: ['info', 'warn', 'error'].includes(e.level) ? e.level : 'info',
  };
}

export function ageText(now, at) {
  if (!finite(at)) return 'never';
  const d = now - at;
  if (d < 2000) return 'just now';
  if (d < 60_000) return `${Math.round(d / 1000)} s ago`;
  return `${Math.round(d / 60_000)} min ago`;
}

// ---- forms ---------------------------------------------------------------------------------------------------

const INT = /^-?\d+$/;
const toInt = (raw) => (typeof raw === 'string' || typeof raw === 'number') && INT.test(String(raw).trim()) ? Number(String(raw).trim()) : NaN;
const inRange = (n, lo, hi) => Number.isInteger(n) && n >= lo && n <= hi;

export function parseSettingsForm(v) {
  const patch = {};
  const errors = [];
  const num = (key, label, lo, hi) => {
    if (v[key] === undefined) return;
    const n = toInt(v[key]);
    if (!inRange(n, lo, hi)) errors.push(`${label} must be a whole number from ${lo} to ${hi}.`);
    else patch[key] = n;
  };
  num('reservedMiB', 'Reserved memory', 0, 65536);
  if (v.gpuTotalMiB !== undefined) {
    if (String(v.gpuTotalMiB).trim() === '') patch.gpuTotalMiB = null;
    else {
      const n = toInt(v.gpuTotalMiB);
      if (!inRange(n, 1, 262144)) errors.push('GPU total must be blank (automatic) or a whole number from 1 to 262144.');
      else patch.gpuTotalMiB = n;
    }
  }
  num('drainTimeoutSec', 'Wait for running requests', 1, 86400);
  num('minDwellSec', 'Minimum time between moves', 0, 3600);
  return { patch: errors.length ? {} : patch, errors };
}

export function parseWorkloadForm(kind, v) {
  const patch = {};
  const errors = [];
  const full = toInt(v.fullGpuMiB);
  if (!inRange(full, 1, 65536)) errors.push('Full GPU need must be a whole number from 1 to 65536 MiB.');
  else patch.fullGpuMiB = full;
  const min = toInt(v.minUsefulGpuMiB);
  if (!inRange(min, 0, 65536) || (inRange(full, 1, 65536) && min > full)) errors.push('Smallest useful GPU share must be from 0 up to the full need.');
  else patch.minUsefulGpuMiB = min;
  if (kind === 'ollama') {
    patch.allowPartial = v.allowPartial === true;
    const raw = String(v.layers ?? '').trim();
    if (raw !== '') {
      const layers = toInt(raw);
      if (!inRange(layers, 2, 1024)) errors.push('Layers must be a whole number from 2 to 1024.');
      else patch.layers = layers;
    } else if (patch.allowPartial) errors.push('Layers are needed to split a model between GPU and CPU.');
  } else {
    patch.reserveWhenIdle = v.reserveWhenIdle === true;
  }
  return { patch: errors.length ? {} : patch, errors };
}

const slug = (s) => String(s).toLowerCase().replace(/[^a-z0-9]+/g, '-').replace(/^-+|-+$/g, '').slice(0, 40);

export function parseAddForm(v) {
  const errors = [];
  const tag = String(v.tag ?? '').trim();
  if (!tag) errors.push('Choose a model to add.');
  const id = String(v.id ?? '').trim() || slug(tag);
  if (tag && !/^[a-z0-9][a-z0-9_-]{0,39}$/.test(id)) errors.push('ID may use lowercase letters, digits, - and _ (up to 40).');
  const name = String(v.name ?? '').trim() || tag;
  const parsed = parseWorkloadForm('ollama', v);
  errors.push(...parsed.errors);
  if (errors.length) return { def: null, errors };
  return { def: { id, name, kind: 'ollama', tag, ...parsed.patch }, errors: [] };
}

export function summaryLine(status) {
  const parts = [];
  for (const w of status.workloads || []) {
    const a = w.actual || {};
    if (w.kind === 'job') {
      if (a.mode === 'gpu') parts.push(`${w.name} on GPU (running).`);
      continue;
    }
    if (a.mode === 'gpu') parts.push(`${w.name} on GPU.`);
    else if (a.mode === 'cpu') parts.push(`${w.name} on CPU.`);
    else if (a.mode === 'partial') parts.push(`${w.name} split: ${a.gpuLayers}/${w.layers} layers on GPU.`);
    else if (a.mode === 'unloaded') parts.push(`${w.name} not loaded.`);
    else parts.push(`${w.name} state unknown.`);
  }
  return parts.join(' ');
}
