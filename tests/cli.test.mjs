// The published path: real app, real CLI, a fake nvidia-smi reading and no Ollama installed at all.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { mkdtemp, rm } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { startApp } from '../src/app.mjs';
import { loadConfig } from '../src/config.mjs';

const ROOT = join(dirname(fileURLToPath(import.meta.url)), '..');
const freePort = () => new Promise((resolve) => { const s = createServer().listen(0, '127.0.0.1', () => { const { port } = s.address(); s.close(() => resolve(port)); }); });

async function boot(t) {
  const stateDir = await mkdtemp(join(tmpdir(), 'vram-broker-cli-'));
  const runner = async (file, args) => ({ stdout: file === 'nvidia-smi' && args.some((a) => a.includes('memory.total')) ? '4096, 100, 3996\n' : '' });
  let app, managerPort;
  for (let tries = 0; !app; tries += 1) {
    managerPort = await freePort();
    const config = loadConfig({
      HOME: stateDir, GPU_STATE_DIR: stateDir, GPU_BACKEND_URL: 'http://127.0.0.1:1', GPU_CPU_BACKEND_URL: 'http://127.0.0.1:2',
      GPU_MANAGER_PORT: String(managerPort), GPU_ROUTER_PORT: String(await freePort()),
    });
    // Another test running in parallel may take the port first.
    try { app = await startApp({ config, runner, publicDir: join(ROOT, 'public'), logger: { info() {}, error() {} } }); } catch (err) { if (err.code !== 'EADDRINUSE' || tries > 4) throw err; }
  }
  t.after(async () => { await app.stop(); await rm(stateDir, { recursive: true, force: true }); });
  const cli = (...args) => {
    const child = spawn(process.execPath, [join(ROOT, 'bin', 'vram-broker.mjs'), ...args], { env: { ...process.env, VRAM_BROKER_URL: `http://127.0.0.1:${managerPort}` } });
    let out = '';
    child.stdout.on('data', (d) => { out += d; });
    child.stderr.on('data', (d) => { out += d; });
    return { child, text: () => out, done: new Promise((resolve) => child.on('exit', (code) => resolve({ code, out }))) };
  };
  return { app, cli };
}
async function until(fn) {
  for (let i = 0; i < 300; i += 1) { const v = await fn(); if (v) return v; await new Promise((r) => setTimeout(r, 50)); }
  throw new Error('condition not reached');
}

test('add a job, run a command under the lease, get its exit code and give the GPU back', async (t) => {
  const { app, cli } = await boot(t);
  assert.equal((await cli('run', 'nope', '--', process.execPath, '-e', '0').done).code, 1);
  assert.equal((await cli('add-job', 'demo', '2000', 'Demo').done).code, 0);
  const run = await cli('run', 'demo', '--', process.execPath, '-e', 'console.log("hello");process.exit(7)').done;
  assert.equal(run.code, 7, run.out);
  assert.match(run.out, /hello/);
  assert.equal((await app.manager.status()).lease, null);
  assert.match((await cli('status').done).out, /3996 MiB free of 4096[\s\S]*Lease: none[\s\S]*demo/);
});

test('--wait queues; --stoppable ends with SIGTERM when the dashboard asks', async (t) => {
  const { app, cli } = await boot(t);
  await cli('add-job', 'demo', '2000').done;
  await cli('add-job', 'next', '1000').done;
  const first = cli('run', 'demo', '--stoppable', '--', process.execPath, '-e', 'setInterval(() => {}, 1000)');
  const held = await until(async () => { const l = (await app.manager.status()).lease; return l?.state === 'active' && l; });
  assert.equal(held.canYield, true);
  const second = cli('run', 'next', '--wait', '--', process.execPath, '-e', 'console.log("my turn")');
  const [q] = await until(async () => { const s = (await app.manager.status()).queue; return s.length && s; });
  await app.manager.switchTo({ id: q.id, queuedAt: q.queuedAt, leaseId: held.id });
  assert.equal((await first.done).code, 130);
  const r = await second.done;
  assert.equal(r.code, 0, r.out);
  assert.match(r.out, /my turn/);
});
