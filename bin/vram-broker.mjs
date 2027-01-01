#!/usr/bin/env node
// vram-broker CLI: borrow the GPU for any command, add jobs, check status. Zero dependencies.
//   vram-broker status
//   vram-broker add-job <id> <MiB> [name]
//   vram-broker run <id> [--wait] [--stoppable] -- <command...>
import { spawn } from 'node:child_process';

const BASE = (process.env.VRAM_BROKER_URL || `http://127.0.0.1:${process.env.GPU_MANAGER_PORT || 3017}`).replace(/\/+$/, '');
const ORIGIN = { Origin: BASE }; // the API only accepts same-origin mutations

async function call(method, path, body, { fatal = true } = {}) {
  let res;
  try {
    res = await fetch(BASE + path, {
      method,
      headers: { 'content-type': 'application/json', ...ORIGIN },
      body: body === undefined ? undefined : JSON.stringify(body),
    });
  } catch (err) {
    if (!fatal) throw err; // the broker restarting must not take a running command down with it
    die(`Cannot reach vram-broker at ${BASE}. Is it running? (systemctl --user status vram-broker)`);
  }
  const json = await res.json().catch(() => ({}));
  return { status: res.status, json };
}

function die(msg, code = 1) { console.error(`vram-broker: ${msg}`); process.exit(code); }

const [cmd, ...args] = process.argv.slice(2);

if (cmd === 'status') {
  const { json } = await call('GET', '/api/status');
  const gpu = json.vram || {};
  console.log(gpu.ok ? `GPU: ${gpu.freeMiB} MiB free of ${gpu.totalMiB}` : `GPU: not readable (${gpu.error || 'unknown'})`);
  console.log(json.lease ? `Lease: ${json.lease.jobId} held by ${json.lease.holder}` : 'Lease: none');
  for (const q of json.queue || []) console.log(`Waiting: ${q.jobId} for ${q.holder}`);
  for (const w of json.workloads || []) console.log(`  ${w.id.padEnd(16)} ${String(w.fullGpuMiB).padStart(6)} MiB  ${w.kind}`);
} else if (cmd === 'add-job') {
  const [id, mib, ...name] = args;
  if (!id || !Number.isInteger(Number(mib))) die('usage: vram-broker add-job <id> <MiB> [name]');
  const m = Number(mib);
  const { status, json } = await call('POST', '/api/workloads', {
    id, name: name.join(' ') || id, kind: 'job', fullGpuMiB: m, minUsefulGpuMiB: m, allowPartial: false, reserveWhenIdle: false,
  });
  if (status !== 200) die(json.error || json.reason || `failed (HTTP ${status})`);
  console.log(`Added job "${id}" (${m} MiB). Run it with: vram-broker run ${id} -- <command>`);
} else if (cmd === 'run') {
  const sep = args.indexOf('--');
  if (sep < 1 || sep === args.length - 1) die('usage: vram-broker run <id> [--wait] [--stoppable] -- <command...>');
  const id = args[0];
  const wait = args.slice(1, sep).includes('--wait');
  const stoppable = args.slice(1, sep).includes('--stoppable'); // the dashboard may ask it to stop: it then gets SIGTERM
  const command = args.slice(sep + 1);
  const probe = await call('GET', '/api/status');
  if (probe.json.vram && probe.json.vram.ok === false) die(`the broker cannot read your GPU (${probe.json.vram.error || 'unknown error'}). Is nvidia-smi installed and working?`, 69);
  const holder = `cli:${command[0]}`;
  const { status, json } = await call('POST', `/api/leases/${id}/acquire`, { holder, wait, canYield: stoppable });
  if (status === 404) die(`unknown job "${id}". Create it first: vram-broker add-job ${id} <MiB>`);
  if (status !== 200) die(json.reason || `could not get the GPU (HTTP ${status})`, 75);
  const leaseId = json.leaseId;
  let child = null;
  let asked = false;
  const beat = setInterval(async () => {
    const reply = await call('POST', `/api/leases/${id}/heartbeat`, { leaseId }, { fatal: false }).catch(() => null);
    if (stoppable && reply?.json.yield && !asked) { asked = true; child?.kill('SIGTERM'); }
  }, stoppable ? 5_000 : 30_000);
  let released = false;
  const release = async () => {
    if (released) return;
    released = true;
    clearInterval(beat);
    await call('POST', `/api/leases/${id}/release`, { leaseId }, { fatal: false }).catch(() => {});
  };
  child = spawn(command[0], command.slice(1), { stdio: 'inherit' });
  for (const sig of ['SIGINT', 'SIGTERM']) process.on(sig, () => child.kill(sig));
  child.on('error', async (e) => { await release(); die(`could not start ${command[0]}: ${e.message}`, 127); });
  child.on('exit', async (code, signal) => { await release(); process.exit(code ?? (signal ? 130 : 1)); });
} else {
  console.log('usage:\n  vram-broker status\n  vram-broker add-job <id> <MiB> [name]\n  vram-broker run <id> [--wait] [--stoppable] -- <command...>');
  process.exit(cmd ? 2 : 0);
}
