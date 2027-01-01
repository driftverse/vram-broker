// Job progress: what a job says about itself in its heartbeats, and what can honestly be derived from it.
// Nothing here affects scheduling. A job that reports nothing simply has no percentage and no estimate.
import { readFile, writeFile, rename, mkdir } from 'node:fs/promises';
import { join } from 'node:path';

const MAX_COUNT = 1_000_000;
const KEEP_RUNS = 10; // recent finished runs remembered per kind of job
const MAX_KEYS = 200;
export const MIN_RUNS = 3; // no time estimate before this many similar runs
const MIN_UNITS = 3;
const STALL_FLOOR_MS = 3 * 60_000;
const STALL_UNKNOWN_MS = 15 * 60_000; // until we know how long this kind of job normally goes quiet
const SILENT_MS = 3 * 60_000;

const finite = (n) => typeof n === 'number' && Number.isFinite(n);
const count = (n) => Number.isInteger(n) && n >= 0 && n <= MAX_COUNT;
const words = (v, max) => (typeof v === 'string' ? v.replace(/[^\p{L}\p{N} .,:;()'x×/+-]/gu, '').trim().slice(0, max) : '');
const median = (list) => { const s = [...list].sort((a, b) => a - b); return s[Math.floor(s.length / 2)]; };

// Returns a clean report, or null when it is unusable.
export function parseProgress(raw) {
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) return null;
  const stage = words(raw.stage, 40);
  if (!stage) return null;
  const counted = count(raw.done) && count(raw.total) && raw.total > 0 && raw.done <= raw.total;
  const b = raw.batch;
  const batched = b && typeof b === 'object' && count(b.at) && count(b.of) && b.at >= 1 && b.at <= b.of && b.of > 1;
  return {
    stage,
    done: counted ? raw.done : null,
    total: counted ? raw.total : null,
    whole: counted && raw.whole === true, // the count covers the entire job, not just this stage
    batch: batched ? { at: b.at, of: b.of } : null,
    similar: words(raw.similar, 60),
  };
}

const validRun = (r) => r && finite(r.ms) && r.ms > 0 && finite(r.gap) && r.gap >= 0;

export function createProgressTracker({ dir = null, log = () => {} } = {}) {
  const runs = new Map(); // jobId|holder|similar -> [{ ms, gap }]
  const file = dir ? join(dir, 'timings.json') : null;
  let saving = Promise.resolve();
  const keyOf = (lease) => `${lease.jobId}|${lease.holder}|${lease.progress?.similar || ''}`;
  const history = (lease) => { const list = runs.get(keyOf(lease)) || []; return list.length >= MIN_RUNS ? list : null; };

  async function load() {
    if (!file) return;
    try {
      for (const [key, list] of Object.entries(JSON.parse(await readFile(file, 'utf8'))).slice(-MAX_KEYS)) {
        if (Array.isArray(list)) runs.set(key, list.filter(validRun).slice(-KEEP_RUNS).map(({ ms, gap }) => ({ ms, gap })));
      }
    } catch (err) { if (err.code !== 'ENOENT') log(`Past job timings could not be read: ${err.message}`); }
  }

  function save() {
    if (!file) return saving;
    const text = JSON.stringify(Object.fromEntries(runs));
    saving = saving.then(async () => {
      await mkdir(dir, { recursive: true, mode: 0o700 });
      await writeFile(`${file}.tmp`, text, { mode: 0o600 });
      await rename(`${file}.tmp`, file);
    }).catch((err) => log(`Past job timings could not be saved: ${err.message}`));
    return saving;
  }

  function update(lease, raw, now) {
    const next = parseProgress(raw);
    if (!next) return;
    const old = lease.progress;
    const started = lease.activeAt ?? lease.requestedAt;
    const moved = !old || old.stage !== next.stage || old.done !== next.done || old.total !== next.total;
    const newCount = !old || old.stage !== next.stage || old.total !== next.total || next.done < old.done;
    lease.progress = {
      ...next,
      changedAt: moved ? now : old.changedAt,
      maxGap: moved ? Math.max(old?.maxGap || 0, now - (old?.changedAt ?? started)) : old.maxGap,
      countFrom: newCount ? { done: next.done, at: now } : old.countFrom,
    };
  }

  // Only runs the job itself called complete are remembered, so stops and failures never skew estimates.
  function finish(lease, now) {
    const p = lease.progress;
    if (!p) return saving;
    const key = keyOf(lease);
    const ms = now - (lease.activeAt ?? lease.requestedAt);
    const list = [...(runs.get(key) || []), { ms, gap: Math.max(p.maxGap, now - p.changedAt) }].filter(validRun).slice(-KEEP_RUNS);
    runs.delete(key);
    runs.set(key, list);
    while (runs.size > MAX_KEYS) runs.delete(runs.keys().next().value);
    return save();
  }

  function remaining(lease, now) {
    const p = lease.progress;
    if (!p) return null;
    const past = history(lease);
    let left = null;
    if (past) left = median(past.map((r) => r.ms)) - (now - (lease.activeAt ?? lease.requestedAt));
    else if (p.whole && p.done - p.countFrom.done >= MIN_UNITS) {
      const perUnit = (p.changedAt - p.countFrom.at) / (p.done - p.countFrom.done);
      left = perUnit * (p.total - p.done) - (now - p.changedAt);
    }
    return left !== null && left > 0 ? Math.round(left) : null; // running over: say nothing rather than "0 left"
  }

  function view(lease, now, since = 0) {
    const p = lease.progress || null;
    const quietMs = now - Math.max(lease.lastHeartbeat, since);
    const past = p && history(lease);
    const limit = past ? Math.max(STALL_FLOOR_MS, 3 * Math.max(...past.map((r) => r.gap))) : STALL_UNKNOWN_MS;
    const stillMs = p ? now - Math.max(p.changedAt, since) : 0;
    const trouble = quietMs > SILENT_MS ? { kind: 'silent', ms: quietMs } : p && stillMs > limit ? { kind: 'stuck', ms: stillMs } : null;
    return {
      stage: p?.stage ?? null, done: p?.done ?? null, total: p?.total ?? null, batch: p?.batch ?? null,
      remainingMs: trouble ? null : remaining(lease, now), trouble,
    };
  }

  return { load, update, finish, view, idle: () => saving };
}
