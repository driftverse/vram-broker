// Pure admission policy for the two lanes. The manager executes the decisions; this module only
// answers "who gets the GPU next" and "who can go to CPU now, in priority order".
//
// GPU lane: one job at a time. The GPU head is the first waiter (in queue order) that fits the
// GPU and does not already hold a CPU lease. It never gets a CPU lease while it can use the GPU,
// because the request is for the GPU first.
//
// CPU lane: every other waiter that can run on CPU is admitted in queue order while host RAM
// allows. A job that does not fit the remaining RAM stops the lane for this tick; a lower-priority
// job does not jump ahead of it. GPU-only jobs are skipped, not counted against RAM.

export function selectGpuHead(waiters, fitsGpu) {
  return waiters.find((entry) => fitsGpu(entry)) || null;
}

export function planCpuAdmission({ waiters, gpuHeadId, cpuAvailableMiB }) {
  let budget = Math.max(0, cpuAvailableMiB);
  const cpu = [];
  const waits = [];
  for (const entry of waiters) {
    if (entry.id === gpuHeadId) continue;
    if (!entry.cpuCapable) {
      waits.push({ id: entry.id, jobId: entry.jobId, reason: 'GPU-only job' });
      continue;
    }
    if (entry.cpuMiB > budget) {
      waits.push({ id: entry.id, jobId: entry.jobId, reason: 'not enough CPU memory' });
      break;
    }
    cpu.push(entry.id);
    budget -= entry.cpuMiB;
  }
  return { cpu, waits };
}