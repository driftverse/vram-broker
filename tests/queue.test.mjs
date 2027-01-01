import { test } from 'node:test';
import assert from 'node:assert/strict';
import { LeaseQueue } from '../src/queue.mjs';

const q = (over = {}) => new LeaseQueue({ now: over.now === undefined ? () => 0 : () => over.now });

test('queue follows model priority and is FIFO only for the same model', () => {
  const queue = q();
  const low = queue.enqueue({ jobId: 'ltxvideo', priority: 3, queuedAt: 100 });
  const high = queue.enqueue({ jobId: 'sd15', priority: 2, queuedAt: 101 });
  const sameModelNext = queue.enqueue({ jobId: 'sd15', priority: 2, queuedAt: 102 });
  assert.equal(queue.head().jobId, 'sd15');
  assert.equal(queue.next().jobId, 'sd15');
  assert.equal(queue.remove(high.id), true);
  assert.equal(queue.head().id, sameModelNext.id); // FIFO for the same model
  assert.equal(low.jobId, 'ltxvideo');
  assert.equal(queue.size, 2);
});

test('queue priority never ages away: a later higher-priority model goes first', () => {
  const queue = q({ now: 9_500 });
  queue.enqueue({ jobId: 'ltxvideo', priority: 3, queuedAt: 0 });
  queue.enqueue({ jobId: 'sd15', priority: 2, queuedAt: 9_000 });
  assert.equal(queue.head().jobId, 'sd15');
  queue.now = () => 11_000;
  assert.equal(queue.head().jobId, 'sd15'); // waiting longer never outranks the model priority list
});

test('queue snapshot reports positions, head, wait time and expiry without mutating', () => {
  const queue = q({ now: 1000 });
  queue.enqueue({ jobId: 'sd15', priority: 2, queuedAt: 900, timeoutMs: 5000 });
  queue.enqueue({ jobId: 'ltxvideo', priority: 3, queuedAt: 950, timeoutMs: 50 });
  queue.enqueue({ jobId: 'flux2', priority: 1, queuedAt: 990, timeoutMs: 10_000 });
  const snap = queue.snapshot(1000);
  assert.equal(snap.length, 3);
  assert.equal(snap.find((e) => e.jobId === 'flux2').head, true);
  assert.equal(snap.find((e) => e.jobId === 'flux2').position, 1);
  assert.equal(snap.find((e) => e.jobId === 'sd15').position, 2);
  assert.equal(snap.find((e) => e.jobId === 'ltxvideo').position, 3);
  assert.equal(snap.find((e) => e.jobId === 'sd15').waitedMs, 100);
  assert.equal(snap.find((e) => e.jobId === 'ltxvideo').expired, true);
  assert.equal(snap.find((e) => e.jobId === 'ltxvideo').head, false);
  assert.equal(queue.size, 3); // snapshot does not drop expired entries; the waiter self-removes
  assert.equal(queue.head().jobId, 'flux2');
});

test('queue remove/clear and duplicate job ids are independent entries', () => {
  const queue = q();
  const a = queue.enqueue({ jobId: 'sd15', priority: 1, queuedAt: 1 });
  const b = queue.enqueue({ jobId: 'sd15', priority: 1, queuedAt: 2 });
  assert.equal(queue.size, 2);
  assert.equal(queue.remove(a.id), true);
  assert.equal(queue.has(a.id), false);
  assert.equal(queue.head().id, b.id);
  queue.clear();
  assert.equal(queue.size, 0);
  assert.equal(queue.head(), null);
});

test('queue never exposes a lease handle: it only orders waiters', () => {
  const queue = q();
  queue.enqueue({ jobId: 'sd15', priority: 1, queuedAt: 0 });
  assert.equal('lease' in queue.head(), false);
  assert.equal(queue.grant, undefined);
  assert.equal(queue.release, undefined);
  assert.equal(queue.size, 1);
});