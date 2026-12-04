# Architecture

## Overview

```
                ┌────────────────────────────────────────────────────┐
                │                 jxl_pipeline.py                    │
                │  CLI → Config → commands (scan/tune/convert/…)     │
                └───────┬────────────────────────────┬───────────────┘
                        │                            │
              ┌─────────▼─────────┐        ┌─────────▼──────────┐
              │  worker pool      │        │  state store       │
              │  (N threads, 1    │        │  pipeline.db       │
              │  thread per child)│        │  SQLite WAL        │
              └─────────┬─────────┘        │  versioned schema  │
                        │                  └─────────┬──────────┘
        ┌───────────────┼───────────────┐            │
   ┌────▼────┐     ┌────▼────┐    ┌─────▼─────┐ ┌────▼─────────────┐
   │  cjxl   │     │  djxl   │    │ audit.jsonl│ │ heartbeat.json  │
   │ encode  │     │ verify  │    │ hash chain │ │ status/report   │
   └────┬────┘     └────┬────┘    └────────────┘ └─────────────────┘
        │               │
   Camera/*.jpg → Camera/*.jxl   (source dir is READ-ONLY to the pipeline)
```

Single file, stdlib only. Everything is designed around one principle:
**a batch over irreplaceable data must be resumable, verifiable, and never
destructive.**

## Data flow (per file)

1. `scan` records `name`, `src_size`, `src_mtime_ns` — the change-detection
   baseline.
2. `convert` (per file, in a worker):
   - re-stats the source (mismatch → `stale`, rescan required)
   - JPEG magic-byte gate (`FF D8 FF`) — non-JPEGs fail permanently
   - SHA-256 of the source (the verification reference)
   - `cjxl` → tmp file (`state/tmp`), single-threaded child
   - SHA-256 of the artifact, `fsync`, atomic `os.replace` into the output
     dir, `fsync` of the directory, mtime mirrored from the source
   - DB update: `pending/stale → encoded` with hashes/sizes/timings
   - inline `verify`: `djxl` round-trip; the reconstructed JPEG must hash
     equal to the original → `encoded → verified`
3. `verify` (independent pass) re-checks artifact hashes (bit-rot) and
   byte-exact reconstruction. Hash mismatch or missing artifact → `stale`
   (auto-repair on the next `convert`).

## State machine

```
                 ┌──────────► missing ◄──────────┐
                 │                               │
 pending ──► encoded ──► verified                │
    │  ▲        │  ▲         │  │                │
    │  │        ▼  │         ▼  │                │
    └──┼────► stale ◄─────────┘  │                │
       │        │                │                │
       │        ▼                │                │
       └──── failed              └──► stale ──────┘
              skipped
```

All transitions are validated against `ALLOWED_TRANSITIONS`; illegal
transitions raise `StateError` (logic-bug guard). Transitions are mirrored in
the audit log.

## Storage

Everything lives under `state/` (all plain files):

| path | purpose |
|---|---|
| `pipeline.db` | SQLite WAL DB: `files`, `runs`, `events`, `meta` |
| `pipeline.lock` | flock singleton (auto-released on process death) |
| `logs/run-<id>.log` | human-readable run log |
| `logs/audit.jsonl` | hash-chained tamper-evident audit stream |
| `heartbeat.json` | live progress for external monitors |
| `backups/` | integrity-checked DB snapshots |
| `reports/` | per-run JSON summaries |
| `tmp/` | atomic-write scratch (never visible under final names) |

### Schema migrations

`meta('schema_version')` + a `MIGRATIONS` dict applied transactionally at
startup. A DB written by a *newer* pipeline version is refused with a restore
hint rather than risked.

### Audit chain

Every audit record embeds `seq`, `prev` (hash of its predecessor) and `hash`
(SHA-256 of the canonical record + predecessor hash). Appends are serialized
across processes with `flock` so concurrent runs cannot fork the chain.
`doctor` verifies the chain end-to-end; records predating the chain are
excluded and counted explicitly.

## Concurrency model

- **Parallelism at the process level**: a `ThreadPoolExecutor` fans out
  `cjxl`/`djxl` children; each child is forced `--num_threads=1` so
  `workers = nproc` saturates the machine without oversubscription.
- **One writer**: mutating commands hold an exclusive `flock` singleton.
  Read-only commands (`status`, `report`, `doctor` without `--fix`,
  `backup`) run lock-free against WAL-consistent reads.
- **DB**: one SQLite connection per thread, WAL, short transactions
  (`busy_timeout` 30 s).
- **Shutdown**: SIGINT/SIGTERM stop new work, let in-flight files finish,
  record state, exit 130. A third signal force-quits. Every partially
  written output remains in `tmp/` and is garbage, never a corrupt final.

## Failure taxonomy

| class | examples | behavior |
|---|---|---|
| `TransientError` | spawn failure, timeout, "source changed since scan" | retry with exponential backoff (capped), then `stale`/`failed` |
| `PermanentError` | corrupt JPEG, magic gate, deterministic decode failure | fail fast, recorded error, no retry |
| `StateError` | illegal lifecycle transition | loud failure; indicates a logic bug |
| `ConfigError` | bad paths/tools/schema/disk | refuse to run, exit 2 |

## Security properties

See [SECURITY.md](../SECURITY.md). Highlights: no shell interpolation, no
network, no privileges, path-safe naming (collision guard), bounded blast
radius per malicious input (magic gate + timeouts + per-file containment),
atomic outputs, hash-chained audit.
