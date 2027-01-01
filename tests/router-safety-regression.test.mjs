import { test } from 'node:test';
import assert from 'node:assert/strict';
import { createRouter } from '../src/router.mjs';
import { fakeBackend, echoHandler, postJson, openStream, sleep } from './helpers/net.mjs';

test('CPU placement never fails over to GPU even when GPU admission is open', async () => {
  const gpu = await fakeBackend('gpu', echoHandler('gpu'));
  const cpu = await fakeBackend('cpu', (_req, res) => { res.writeHead(503); res.end(); });
  const router = createRouter({ backends: { gpu: gpu.url, cpu: cpu.url } });
  try {
    const port = await router.listen(0);
    router.setPlan('m', { route: 'cpu' });
    const response = await postJson(port, '/api/chat', { model: 'm' });
    assert.equal(response.status, 502);
    assert.equal(gpu.seen.length, 0);
  } finally { await router.close(); await cpu.close(); await gpu.close(); }
});

test('router close waits for an active stream without cutting it', async () => {
  let release;
  const gate = new Promise((resolve) => { release = resolve; });
  const gpu = await fakeBackend('gpu', async (_req, res) => { res.writeHead(200); res.write('first'); await gate; res.end('last'); });
  const cpu = await fakeBackend('cpu', echoHandler('cpu'));
  const router = createRouter({ backends: { gpu: gpu.url, cpu: cpu.url } });
  try {
    const port = await router.listen(0);
    router.setPlan('m', { route: 'gpu' });
    const stream = openStream(port, { path: '/api/chat', body: { model: 'm' } });
    assert.equal(await stream.nextChunk(), 'first');
    let closed = false;
    const closing = router.close().then(() => { closed = true; });
    await sleep(30);
    assert.equal(closed, false);
    release();
    await stream.finished();
    await closing;
    assert.equal(stream.error, null);
    assert.equal(stream.chunks.join(''), 'last');
  } finally { release(); await router.close(); await cpu.close(); await gpu.close(); }
});
