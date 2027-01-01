// Job wait queue for GPU leases.
//
// Ordering is strict and documented so clients can predict it: the requested job's priority-list
// rank wins, and requests for the same job are FIFO. Waiting longer never changes model priority.
// The one exception is the operator: an entry pinned with "Run next" goes ahead of every unpinned
// entry (the most recent pin first) until it is granted, cancelled or gone.
//
// The queue never owns or modifies a lease. The manager only hands the GPU to the head when it has
// already verified that no lease is active, so a queued request can never preempt a running one.
// Entries carry their own deadline; `next()` skips expired entries, but the owning waiter removes
// itself when its promise settles (including cancellation/timeout), so an expired entry cannot
// outlive its caller.

export class LeaseQueue {
  constructor({ now = () => Date.now() } = {}) {
    this.entries = new Map(); // id -> entry
    this.seq = 0;
    this.now = now;
  }

  // Ordering is strict and documented so clients can predict it: the model's priority wins, then
  // FIFO within that model, then the job's own priority as a tie-breaker, then arrival order.
  // Requests for the same model are therefore FIFO even if they arrive as different job ids.
  _rank(a, b) {
    if ((a.pinnedAt ?? null) !== (b.pinnedAt ?? null)) return (b.pinnedAt ?? -Infinity) - (a.pinnedAt ?? -Infinity);
    const aModel = a.modelPriority ?? a.priority;
    const bModel = b.modelPriority ?? b.priority;
    if (aModel !== bModel) return aModel - bModel;
    if (a.queuedAt !== b.queuedAt) return a.queuedAt - b.queuedAt;
    if (a.priority !== b.priority) return a.priority - b.priority;
    return a.seq - b.seq;
  }

  // The entry that should be served next, or null when the queue is empty. Expired entries are
  // skipped (their callers must time out and remove themselves).
  head(now = this.now()) { return this.next(now); }

  next(now = this.now()) {
    const live = [...this.entries.values()].filter((e) => e.deadline > now);
    return live.sort((a, b) => this._rank(a, b))[0] || null;
  }

  get size() { return this.entries.size; }

  has(id) { return this.entries.has(id); }

  get(id) { return this.entries.get(id) || null; }

  enqueue({ jobId, holder = 'unknown', priority = Number.MAX_SAFE_INTEGER, timeoutMs = Number.MAX_SAFE_INTEGER, queuedAt = this.now(), fallback = false, fallbackAfterMs = 0, meta, modelId = jobId, modelPriority = priority, cpuCapable = false, cpuMiB = 0, pinnedAt = null } = {}) {
    if (typeof jobId !== 'string' || !jobId) throw new Error('jobId is required');
    const entry = {
      id: `q${++this.seq}`,
      jobId,
      holder,
      priority,
      modelId,
      modelPriority: Number.isFinite(modelPriority) ? modelPriority : priority,
      cpuCapable: Boolean(cpuCapable),
      cpuMiB: Number.isFinite(cpuMiB) && cpuMiB > 0 ? cpuMiB : 0,
      queuedAt,
      deadline: queuedAt + timeoutMs,
      fallback: Boolean(fallback),
      fallbackAfterMs: Math.max(0, Number(fallbackAfterMs) || 0),
      meta: meta ?? null,
      pinnedAt,
      cancelled: false,
    };
    this.entries.set(entry.id, entry);
    return entry;
  }

  remove(id) { return this.entries.delete(id); }

  removeWhere(predicate) {
    let removed = 0;
    for (const [id, entry] of this.entries) if (predicate(entry, id)) { this.entries.delete(id); removed += 1; }
    return removed;
  }

  clear() { this.entries.clear(); }

  snapshot(now = this.now()) {
    const ranked = [...this.entries.values()].sort((a, b) => this._rank(a, b));
    const position = new Map(ranked.map((e, i) => [e.id, i + 1]));
    const head = this.next(now);
    return [...this.entries.values()].map((entry) => ({
      id: entry.id,
      jobId: entry.jobId,
      holder: entry.holder,
      priority: entry.priority,
      position: position.get(entry.id) ?? null,
      queuedAt: entry.queuedAt,
      deadline: entry.deadline,
      waitedMs: Math.max(0, now - entry.queuedAt),
      waitingMs: Math.max(0, entry.deadline - now),
      head: entry.id === head?.id,
      expired: entry.deadline <= now,
      fallbackRequested: entry.fallback,
      fallbackAfterMs: entry.fallbackAfterMs,
      modelId: entry.modelId,
      cpuCapable: entry.cpuCapable,
      cpuMiB: entry.cpuMiB,
      meta: entry.meta,
      pinned: entry.pinnedAt !== null,
    }));
  }
}