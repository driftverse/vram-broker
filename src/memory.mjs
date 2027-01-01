// Host RAM probe. Reads /proc/meminfo (MemTotal/MemAvailable) and exposes a small snapshot.
// The manager only needs to decide whether a CPU lease fits; it does not try to be a cgroup.
import { readFile } from 'node:fs/promises';

const KiB_TO_MIB = 1024;

function parseMeminfo(text) {
  const field = (name) => {
    const match = new RegExp(`^${name}:\\s+(\\d+)\\s+kB`, 'm').exec(text);
    return match ? Number(match[1]) / KiB_TO_MIB : null;
  };
  const totalMiB = field('MemTotal');
  const availableMiB = field('MemAvailable');
  if (!Number.isFinite(totalMiB) || !Number.isFinite(availableMiB)) return null;
  return { totalMiB, availableMiB };
}

export function createProcMemory({ file = '/proc/meminfo', now = () => Date.now(), read = readFile } = {}) {
  return {
    async snapshot() {
      let text;
      try {
        text = await read(file, 'utf8');
      } catch (err) {
        return { ok: false, at: now(), error: `could not read ${file}: ${err.message}` };
      }
      const values = parseMeminfo(text);
      if (!values) return { ok: false, at: now(), error: 'could not parse MemTotal/MemAvailable' };
      return { ok: true, at: now(), ...values };
    },
    async availableMiB() {
      const snap = await this.snapshot();
      return snap.ok ? snap.availableMiB : 0;
    },
  };
}