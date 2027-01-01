# vram-broker

Share one small GPU between the things that want it.

If you have a single GPU (say 4–8 GB) and several jobs fighting over it (image generation, video renders, a local LLM, a vision model), they crash each other with out-of-memory errors. `vram-broker` is a tiny service that makes them take turns: each job asks for a lease, gets the GPU when it's free, and hands it back when done. Lower-priority models are moved aside (to CPU, if you use the optional Ollama router) and brought back afterwards.

It works with **any command**. No code changes and no dependencies, just Node.js 22+.

```sh
vram-broker add-job sdxl 3000                 # tell it the job needs ~3000 MiB
vram-broker run sdxl -- python generate.py    # waits for the GPU, runs, gives it back
```

If the command crashes or is killed, the lease is released. If a job dies without releasing, its lease expires once it has been silent for the lease timeout (20 minutes by default) and its GPU memory is really free. A reboot clears it at once.

Status: experimental. Built and tested on one machine (4 GB Quadro P1000). Calibrate the memory numbers for your own GPU.

## Install (Linux with systemd)

```sh
git clone https://github.com/driftverse/vram-broker
cd vram-broker
./install.sh
```

That checks Node and your GPU, installs a user service, starts it and puts `vram-broker` in `~/.local/bin`. Re-running is safe. `./install.sh --uninstall` removes it again.

Open **http://127.0.0.1:3017** for the dashboard: GPU memory, what is running and how far along it is, what is waiting, priority order, settings.

## Queue and progress

Waiting jobs form a queue: the priority list decides who goes first, and requests for the same job are first come, first served. A running job is never interrupted to make room. From the dashboard you can:

- **Run next**: put a waiting job ahead of the priority list for one run.
- **Stop** / **Stop and switch**: ask the running job to finish its current step and hand over. Offered only for jobs that said they can stop cleanly. The broker never kills anything.
- **Cancel**: take a job out of the queue.

Jobs can report progress with their heartbeat, and the dashboard shows it as a bar. A job that reports nothing shows "Working", never an invented percentage. Time left appears after three similar runs have completed, and a job that goes quiet for much longer than usual is flagged.

Want to try it without installing anything? `npm test` runs the suite against fake backends and a fake GPU, and `node scripts/demo.mjs` starts a simulated dashboard on port 3099.

No systemd? Run it by hand: `GPU_ROUTER_PORT=11433 node src/main.mjs`. Without that variable the optional Ollama router binds port 11434, the default Ollama port, so set it if Ollama already runs on your machine.

## Commands

| Command | What it does |
|---|---|
| `vram-broker status` | GPU memory, current lease, known jobs |
| `vram-broker add-job <id> <MiB> [name]` | Register a job and how much VRAM it needs |
| `vram-broker run <id> [--wait] [--stoppable] -- <cmd…>` | Take the lease, run the command, release. `--wait` queues instead of failing when the GPU is busy. `--stoppable` lets the dashboard stop it: the command gets SIGTERM |

The `vram-broker run` CLI acquires a GPU lease only; CPU fallback is currently available through the lease API, not the generic CLI command.

CPU fallback is opt-in per request. The job must declare `cpuCapable: true` and a positive `cpuMiB`, and the request must send `"fallback": true` (`allowCpuFallback`, the 0.2 name, still works). The broker prefers the GPU and grants a CPU lease when the GPU is busy or cannot fit the job. A waiting request tries the GPU for its whole timeout first, or for `cpuFallbackAfterMs` if you send it. A CPU lease needs `cpuMiB` plus the `cpuReserveMiB` setting (default 1024) to fit in the memory Linux reports as available, and each job can hold one. The response says `placement: "cpu"`. The broker does not run or check your CPU code, and the RAM figure is yours to supply.

Measure real VRAM with `nvidia-smi` while your job runs and add a margin. The broker plans with the number you give it and can't see inside your process.

## From your own code

The CLI is a thin wrapper over a plain HTTP API on loopback, so any language works:

```
POST /api/leases/<job>/acquire    {"holder": "my-script", "wait": true}     -> {"ok": true, "leaseId": "...", "placement": "gpu"}
POST /api/leases/<job>/heartbeat  {"leaseId": "..."}                        (every ~30 s)
POST /api/leases/<job>/release    {"leaseId": "..."}
GET  /api/status                  lease, queue, resting, cpuLeases, vram, workloads, events
POST /api/workloads               {"id","name","kind":"job","fullGpuMiB","minUsefulGpuMiB","allowPartial":false}
```

Optional extras:

- **Progress**: add `"progress": {"stage": "Drawing", "done": 3, "total": 8}` to a heartbeat. Also understood: `"whole": true` (the count covers the entire job), `"batch": {"at": 4, "of": 5}`, and `"similar": "512x512"` (time estimates only compare runs with the same text). Send `"completed": true` with the release when the work succeeded, so the run counts towards estimates.
- **Stopping cleanly**: send `"canYield": true` with acquire. When the dashboard asks for the GPU, a heartbeat answers `"yield": true`: finish the current step, free the memory and release. Heartbeat every few seconds if you use this.
- **Background jobs** that give up waiting and ask again later: send `"returns": true` with acquire, and they stay visible on the dashboard in between.

Mutating calls must send an `Origin` header matching the service address.

## Optional: Ollama CPU/GPU router

The service also runs a streaming router in front of two Ollama instances (one GPU, one CPU-only). It moves models between them by priority and drains in-flight requests first. It listens on `127.0.0.1:11433` by default, so it never displaces an Ollama you already run. Example units are in `deploy/`: edit the paths, and the CPU instance must disable CUDA and Vulkan discovery. Model entries are added in the dashboard or with `POST /api/workloads` (`"kind": "ollama"` plus a `tag`).

## About the built-in example jobs

A fresh install includes example jobs (`musetalk`, `sdxl`, `flux2`, and so on) and one model (`lfm3`) with budgets measured on the author's machine. They are examples, not recommendations. Edit or remove them in the dashboard and set your own.

## Limits

- One GPU. Multi-GPU and multi-user isolation are not supported.
- Cooperative: jobs that don't ask for a lease aren't scheduled. It doesn't create VRAM or make anything faster.
- If a GPU model load fails in a way that could still be using memory, the broker blocks new GPU work until that is resolved. If you know the GPU is clear, `POST /api/quarantine/clear` lifts it.
- Before freeing memory it waits for tracked requests to finish. If they can't, it reports the blocked change instead of killing them.
- A crash or restart of the service can still interrupt requests. Router failover only happens before response bytes are sent.

## Security

- Everything binds to loopback. Local users and processes are trusted.
- Don't put the Ollama router or backends on a public tunnel. They have no authentication of their own.
- Remote dashboard access is possible through Cloudflare Access (validated JWT, owner email); see `src/config.mjs` for the `GPU_ACCESS_*` variables. Remote lease operations are always denied.
- Browser mutations need a matching Origin, static files are allowlisted, request bodies are size-limited, and the system runner only allows fixed GPU queries and `systemctl --user is-active`.
- Prompts pass through the router to your local backends. Protect logs, screenshots and state when sharing.
- This has had a self-review, not an independent audit.

## Configuration

Environment variables (set in the unit file): `GPU_STATE_DIR` (default `~/.config/vram-broker`), `GPU_MANAGER_PORT` (3017), `GPU_ROUTER_PORT`, `GPU_BACKEND_URL`, `GPU_CPU_BACKEND_URL`, `GPU_PUBLIC_HOST`, `GPU_ACCESS_ISSUER`, `GPU_ACCESS_AUD`, `GPU_OWNER_EMAIL`, `GPU_RECONCILE_MS`. Defaults and validation: `src/config.mjs`.

## Upgrading from 0.2

Settings, jobs and priorities carry over. Changed in `/api/status`: `cpuLease` is now the list `cpuLeases`, `vram.accountingGpuMiB` is `vram.managedMiB`, and `vram.memAvailableMiB` moved to `cpu`. If a saved state file is damaged or missing after first use, the broker now refuses to start instead of silently using defaults.

## Project

Formerly `hermes-gpu-manager`. Independent community project, not affiliated with Nous Research. Built for a home server running [Hermes Agent](https://github.com/NousResearch/hermes-agent), but it has no dependency on it. The auth/JWT/config helpers were first written for the author's local studio integration and reused here. Developed with AI assistance. No model weights or personal media are included; third-party licenses remain separate.

Bug reports and non-sensitive test results are welcome in [Issues](https://github.com/driftverse/vram-broker/issues). Include Node and GPU details, steps to reproduce and sanitized errors, never tokens, prompts or state files.

MIT licensed, see [LICENSE](LICENSE).
