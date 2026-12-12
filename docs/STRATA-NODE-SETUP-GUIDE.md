# Strata Node Setup Guide — Qwen4-35B-A3B on RTX 3060-class hardware

Written after setting up dougie-X570-AORUS-ELITE (Dec 2026). Covers what to do, why, and how to verify.

## TL;DR

- Install Strata + uv, download the model to the SSD, never the HDD.
- Serve with MTP drafting enabled, loopback only, spec window 2, `--kv k8v4`.
- Benchmark before touching anything else.
- If decode speed is catastrophically slow (~10-20 tok/s instead of ~100), check which disk the PLE/second model shard lives on before tuning anything else. Random 4 KiB reads on an HDD will silently destroy performance.

## Hardware reference (the node this was tuned on)

| Component | Spec | Notes |
|---|---|---|
| GPU | RTX 3060 12 GB | 360 GB/s VRAM bandwidth, sm_86 |
| CPU | i5-9600K (6C/6T) | No AVX-512, AVX2 only — engine reports "CPU expert kernels: AVX-2" |
| RAM | 30 GB | Model needs ~23 GB resident; keep ≥7 GB free |
| Disk | SSD (root) + HDD (/data, 1 TB) | The HDD is the trap — see below |
| OS | Ubuntu 24.04, driver 570.x | CUDA UMD 13.x |

Expected decode speed when everything is right: **~90-105 tok/s** (single stream, thinking off, MTP on). With thinking/reasoning enabled: expect ~70-85% of that (more tokens, more KV).

## The big lesson: SSD vs HDD

### What happened

The model files were downloaded to `/data/strata/` — a spinning HDD. Everything "worked": the server started, loaded, answered requests. But decode ran at ~14-22 tok/s instead of ~100. That's a 5-7× gap that looks like a GPU/config/drafter problem, and it is none of those.

### Why it's so bad

The Qwen4-35B-A3B UD-IQ4_XS distribution is two shards:

- **Shard 1 (~20 GB):** the main trunk. Loaded into RAM/VRAM at startup; read sequentially once. HDD is fine for this.
- **Shard 2 (~11 GB, `...-00002-of-00002.gguf`):** carries the PLE table (160 million rows) and per-token expert-lookup data. Strata does **random 4 KiB reads** against this file during every prompt.

HDD random 4 KiB IOPS are ~100-200. SSDs do tens of thousands. The engine even measured it at startup and printed the warning — read your logs:

```
WARNING: --ple-io direct measures slow here (284 rows/s, about 1 MB/s of random 4 KiB reads)
WARNING: the n-gram table (...) is on a rotational disk (sdb): --ple-io direct reads it
         at random and can stall a prompt for minutes
```

If you see "rotational disk" or a rows/s figure under ~1000, move the files to SSD. No amount of flag tuning fixes physics.

### The rule

**Model weights, PLE shards, and any `--native` / `--ple-gguf` target must live on SSD/NVMe.** Use the HDD only for cold storage (downloads, backups, old models you're not serving).

If you must serve from a HDD (no SSD space), pass `--ple-io mmap` so the OS page cache can hold hot rows in RAM — but you still need enough free RAM for the working set, and first-token latency will be bad on cold cache. `--ple-io ram` pins the whole table in RAM (needs ~11+ GB free) — fastest, but only viable with ≥16 GB spare RAM.

### Space check before download

The full download is ~32 GB (20 GB trunk + 11 GB PLE shard + ~1 GB mmproj + MTP sidecar ~0.9 GB). Verify:

```bash
df -h /path/you/plan/to/use   # need ≥ 40 GB free on SSD
```

If the SSD can't fit it, either delete old models or accept the mmap compromise above. Do not just symlink the HDD path and hope — that's how we lost a day.

## Installation

```bash
# 1. uv (if not present)
curl -LsSf https://astral.sh/uv/install.sh | sh

# 2. Strata CLI
uv tool install strata          # verified working: v0.2.29 / terminal 0.1.78 / engine 0.1.77

# 3. Confirm
strata --version
strata presets list             # sanity check the install
```

The engine binary lands under `~/.local/share/strata/components/shapes/q4_lite/engine/<ver>-linux-x86_64-cuda-cuda13/strata`. The `strata` binary (Unsloth GGUF path) is the fast one. `strata-q4-lite` (the `.strata` tier format) runs ~9-10 tok/s on the same hardware — always use the GGUF path.

## Model download

Download to the SSD location you'll serve from. With Strata:

```bash
strata serve --family qwen --model qwen4-35b-a3b --data-dir /path/on/ssd/strata ...
```

or pre-download with the fetch subcommand if your version has it. You should end up with a folder containing:

```
Qwen4-35B-A3B-UD-IQ4_XS-00001-of-00002.gguf   (~20 GB)
Qwen4-35B-A3B-UD-Q4_K_XL-00002-of-00002.gguf   (~11 GB, the PLE shard)
trunk40-UD-IQ4_XS.gguf                          (~19 GB, converted trunk)
mmproj-BF16.gguf                                (~0.9 GB, vision — skip with --vision off)
expert-profile-40x256.bin
mtp-rt/                                         (MTP draft sidecar)
```

**MTP drafting matters a lot** — it's worth ~1.5-2× on this model. Don't skip the sidecar download.

## Serving

Working command from the tuned node (adjust paths):

```bash
strata serve \
  --engine-path /path/on/ssd/strata \
  --pack /path/on/ssd/strata/packs/qwen4-35b-a3b-ud-iq4_xs \
  --native /path/on/ssd/strata/models/qwen4-35b-a3b/trunk40-UD-IQ4_XS.gguf \
  --native-dense-gguf /path/on/ssd/strata/models/qwen4-35b-a3b/trunk40-UD-IQ4_XS.gguf \
  --ple-gguf /path/on/ssd/strata/models/qwen4-35b-a3b/Qwen4-35B-A3B-UD-Q4_K_XL-00002-of-00002.gguf \
  --expert-profile /path/on/ssd/strata/models/qwen4-35b-a3b/expert-profile-40x256.bin \
  --expert-cache auto \
  --prefill 4096 \
  --vram-reserve-mib 384 \
  --kv k8v4 \
  --spec 2 \
  --max-context 262144 \
  --kv-grow \
  --ple-io mmap \
  --mtp /path/on/ssd/strata/models/qwen4-35b-a3b/mtp-rt \
  --mtp-spec 3 \
  --gpu 0 \
  --host 127.0.0.1 --port 8080 \
  --no-api-key \
  --no-tui
```

### Key flags and why

| Flag | Value | Why |
|---|---|---|
| `--spec 2` | 2 | MTP draft window. Unsloth measured 2 as the sweet spot on 3060-class cards; 3-4 pushes the draft model into VRAM contention and slows things down. |
| `--ple-io mmap` | mmap | PLE table I/O mode. `direct` = random reads (needs SSD); `mmap` = OS-cached (works on HDD with enough RAM); `ram` = pinned (fastest, needs ~11 GB spare). |
| `--kv k8v4` | k8v4 | Measured winner (98.0 tok/s vs 91.1 for int8): INT8 K + rotated Q4_0 V, 816 B/cell. See KV section below. `int8` is the safe fallback. |
| `--kv-grow` | flag | KV occupies VRAM only for cells a request actually reaches. Frees room for the expert cache. |
| `--vram-reserve-mib 384` | 384 | Leave headroom for the driver. Below ~450 MiB free the driver starts spilling to system RAM and decode tanks. 384 was stable on the 3060; bump to 448-512 if you see spills. |
| `--prefill 4096` | 4096 | Prefill chunk size. `auto` works too but on 12 GB the engine caps it at 8192 anyway to protect expert slots. |
| `--host 127.0.0.1` | loopback | Relay worker policy requires loopback-only. |

## Context length

The comparison node (dougie-X570-3080) pins `--max-context 262144`. This node now runs 262144 with `--kv k8v4` — tested 2026-12-12: decode stays at 90-99 tok/s and the server is stable, because kv-grow only spends VRAM on cells a request actually reaches. If you drop back to int8 KV, re-verify VRAM headroom before maxing context "just in case"; the expert cache needs that room.

## Benchmarking: what to run and when

### 1. Baseline decode (the number that matters)

```bash
# Single stream, thinking off, 400 tokens, temperature 0
# (use the streaming benchmark script — counts completion_tokens / wall time)
```

Expected: ≥ 85 tok/s on RTX 3060 12GB with everything correct. If you see 10-25 tok/s → go to the Troubleshooting section below.

### 2. Thinking-on decode

Same prompt with `enable_thinking: true`. Expect ~70-85% of baseline. If thinking-on is slower than baseline by more than that, KV cache is thrashing — check `--max-context` and `--kv-resident`.

### 3. Throughput under parallel load (only if you run >1 slot)

The relay worker runs `--slots 1`. If you increase slots, re-run the baseline per slot — parallel slots on a 12 GB card will contend for VRAM and each slot gets slower.

### 4. Time-to-first-token (TTFT)

Measure separately from decode. TTFT is dominated by prefill speed and PLE read speed. If TTFT is >2s on a short prompt, the PLE file is probably on the HDD (see above).

### When to re-benchmark

- After any Strata version upgrade
- After moving model files between disks
- After changing `--spec`, `--kv`, `--max-context`, or `--vram-reserve-mib`
- After a driver/CUDA update

### Benchmarking pitfalls (learned the hard way)

- **Count tokens, not SSE chunks.** A streaming bench that incremented a counter per `data:` chunk reported 0.2 tok/s on a ~100 tok/s server — the engine batches several tokens per chunk. Use the non-streaming response's `usage.completion_tokens` divided by wall time, or count deltas properly.
- **The model thinks.** The config ships with thinking level "high", so most generated tokens are `reasoning_content`, not `content`. Counting only `content` massively undercounts; count both fields or pin thinking off for decode benchmarks.
- **Wait for server-ready before benchmarking.** Model load takes ~3-4 minutes. A script that gives up waiting will silently benchmark a dead server and report ~0 tok/s. Poll `/v1/models` until it answers (allow 6 min) before starting.
- **Kill the old server before A/B testing.** Config changes (`--kv`, `--max-context`, …) need a full restart, and port 8080 will still be held by the previous instance — the new one fails to bind and you benchmark nothing.

## KV cache quantization: tested, results

From the wiseaser repo idea list — we tested KV cache quantization on this hardware because 4-bit KV could free VRAM for the expert cache. Result: it doesn't hurt speed, and the hybrid k8v4 was actually fastest.

Measured (single stream, 500 tokens, temp 0, median of 3 runs):

| `--kv` variant | Median tok/s | VRAM/cell | Notes |
|---|---|---|---|
| int8 (baseline) | 91.1 | 1,056 B | int8 codes + fp16 scale per 64 values |
| q4_0 | 89.8 | ~528 B | 4-bit K+V after Hadamard rotation |
| fp8 | 95.3 | 1,056 B | E4M3 K and V |
| **k8v4 (winner)** | **98.0** | **816 B** | INT8 K + rotated Q4_0 V |

**Why k8v4 wins:** attention scores come from K, so keeping K at full INT8 precision costs nothing in quality where it matters, while V (the payload that gets weighted and summed) tolerates 4-bit fine. You get most of q4_0's VRAM savings with int8-level score accuracy — and it was the fastest in practice (within noise of fp8, but with 23% less KV memory than int8).

**Decision: fleet default is `--kv k8v4`.** This node runs it.

Re-confirmed 2026-12-12 after an int8 experiment: this node was briefly switched to `--kv int8` on suspicion that the 4-bit V payload hurt codegen quality. An A/B test (10 single-file HTML game generations per quant, identical prompt, no max_tokens cap) showed no measurable difference — 2/10 broken files under int8 vs 1/10 under k8v4, and the broken files shared the same failure modes under both quants (`particles is not iterable` ×3, one syntax error). 4-bit V does not measurably hurt chat, reasoning, or codegen on this hardware.

What you give up with k8v4 (vs int8): the V payload is 4-bit, so tasks that need verbatim-exact recall — long quotes, code spans, digit strings, rare tokens copied from context — lose a little fidelity, and very-long-context needle-in-haystack retrieval is the plausible weak spot. Chat, summarization, reasoning, and coding assistance are unaffected in practice. What you do not lose: attention scores (K stays INT8 — "exact attention scores" per the engine's own docs), speed, or anything else; and you gain ~23% less KV VRAM per cell for the expert cache.

Caveat: these were short-context runs (a few hundred tokens). At very long contexts the KV memory pressure matters more, and k8v4's smaller cells leave more VRAM for the expert cache — so the ranking should hold or improve.

## 256k context: measured (the number that was asked for)

With `--kv k8v4 --max-context 262144` on this box (RTX 3060 12GB):

| Test | Result |
|---|---|
| Short prompt, 500 tokens | 90.3 tok/s median (86.6 / 94.0 / 90.3), TTFT 0.1-0.4s |
| ~19k-token prompt + 500 generated | 99.1 tok/s decode median (83.6 / 102.8 / 99.1) |
| Prefill of ~19k tokens (cold) | 13.3s TTFT (~1,400 tok/s prefill) |
| Prefill of same prompt (warm) | 0.1s TTFT — conversation cache makes re-reads free |

Takeaways:

- **Going to 256k context costs nothing in decode speed.** 90-99 tok/s at 256k is the same as at 8k. The quantized KV + kv-grow means VRAM is only consumed by cells a request actually reaches.
- **Long contexts are a prefill story, not a decode story:** the first ~19k tokens took 13.3s once; the conversation cache then made the re-read 0.1s. If your workload rewrites history every turn (agents that resend the whole transcript), enable `--prompt-cache-spread` so rewritten turns only re-read the delta.
- **Expert-cache hit rate stayed ~90%** even under the long-prompt test — the PCIe expert streaming is not the bottleneck at any context length here.

Headline answer: ~90-100 tok/s decode at 256k context on this card.

## Troubleshooting

### Decode is 10-25 tok/s (the HDD trap)

**Symptom:** Server works, answers are correct, but ~5-7× slower than expected. GPU utilization looks fine. No OOM errors.

Check:

```bash
# 1. Read the engine log for PLE warnings
grep -i "rotational\|ple-io\|rows/s" ~/.local/state/strata/launch/*.engine.log

# 2. Confirm which disk the model is on
lsblk -o NAME,ROTA,SIZE,MOUNTPOINT   # ROTA=1 means HDD
df -h /path/to/model/files

# 3. Check what process is hitting the disk
iotop -aoP | grep -i strata
```

Fix: Move the PLE shard (shard 2) and trunk to SSD. Update the serve command paths. Restart. Re-benchmark.

### OOM / CUDA out of memory

- Reduce `--max-context` (131072 → 65536)
- Reduce `--kv-resident` if set
- Check nothing else is on the GPU (nvidia-smi)
- Verify `--vram-reserve-mib` ≥ 384

### Decode starts slow after a while, then recovers

The driver is spilling GPU memory to system RAM. Increase `--vram-reserve-mib` to 448 or 512. Also check for browser/game/desktop processes on the GPU.

### First request is slow, subsequent ones are fast

Normal — model loading + PLE cache warming. Not a bug.

### MTP draft acceptance is low (<50%)

Check the MTP sidecar downloaded correctly and `--mtp-spec 3` is set. If acceptance is still low, the draft model may be mismatched to the quant — re-download the sidecar.

## Performance reference numbers

| Config | tok/s (single stream) | Notes |
|---|---|---|
| RTX 3060 12GB, SSD, MTP on, spec 2, thinking off | ~95-105 | Target |
| Same, thinking on | ~70-85 | Expected |
| Same, but PLE on HDD | ~14-22 | The trap |
| RTX 3080 10GB (comparison node) | ~104 (relay avg) | Relay avg includes cached/short responses |

Note on the 3080 node's "104 tok/s": that's a relay-computed average over all requests including short/cached ones. Don't treat it as a cold-start decode benchmark. A 10 GB card cannot hold this model resident either.

## Checklist for a new node

- [ ] nvidia-smi shows the right GPU, driver ≥ 550
- [ ] df -h on the intended model path shows ≥ 40 GB free on SSD
- [ ] lsblk confirms the model path is on a ROTA=0 device
- [ ] Strata installed (strata --version works)
- [ ] Model downloaded to SSD path, all shards + MTP sidecar present
- [ ] Serve command uses SSD paths for --native, --ple-gguf, --pack
- [ ] Serve command has --kv k8v4 (measured winner; see KV section)
- [ ] Server starts, no "rotational disk" or "rows/s" warnings in engine log
- [ ] Baseline benchmark ≥ 85 tok/s (thinking off)
- [ ] Sanity-check generation quality once on the new node (k8v4 quantizes V to 4-bit; fine for chat/summarization/code, watch verbatim-recall tasks)
- [ ] Relay worker configured with --backend http://127.0.0.1:8080/v1 --slots 1
- [ ] Relay worker advertises the full context window: --context qwen4-35b-a3b-ud-iq4_xs=262144 in start-worker.sh (auto-detection can go stale); confirm 262144 appears in worker.log
- [ ] Worker connects to relay, shows up in dashboard

## Files referenced

- This guide: ~/Documents/Default Project/STRATA-NODE-SETUP-GUIDE.md
- Strata config (tuned node): ~/.local/state/strata/launch/ud-iq4_xs-128k.json
- Engine log: ~/.local/state/strata/launch/ud-iq4_xs-128k.engine.log
- KV A/B test script: ~/Documents/Default Project/test-kv-proper.sh
- 256k context test script: ~/Documents/Default Project/test-256k.sh
- Raw results: ~/Documents/Default Project/kv-quant-results.txt, 256k-output.log
- Live monitor (GPU + Strata status, port 8899): ~/Documents/Default Project/monitor/server.py
