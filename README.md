# jxl-pipeline

Robust **lossless JPEG → JPEG XL** batch pipeline.

Converts a directory of JPEGs to `.jxl` using [libjxl][libjxl] **lossless JPEG
recompression** (`jbrd`): the decoder reconstructs the *byte-identical*
original JPEG — metadata included — from the `.jxl` alone. Every file is
round-trip verified (decode + SHA-256 against the original) before it is
marked verified, so "lossless" is proven per file, not assumed.

**Zero infrastructure.** State is a single SQLite file via Python's stdlib
`sqlite3` (WAL mode): no database server, no Docker, no daemons, no
third-party Python packages. Everything else is plain files.

[libjxl]: https://github.com/libjxl/libjxl

## Features

- **Lossless by construction** — `--lossless_jpeg=1 -d 0`; byte-exact JPEG
  reconstruction, verified per file by SHA-256 round-trip
- **Resumable + self-healing** — skip completed work; detect modified
  sources, changed settings and bit-rot; re-queue and repair automatically
- **Reliability** — versioned schema migrations, atomic durable
  writes (tmp + fsync + rename), singleton locking with stale detection,
  retries with exponential backoff, per-file timeouts, graceful shutdown
- **Tamper-evident audit** — SHA-256 hash-chained JSONL audit log, verified
  by `doctor`
- **State machine** — validated lifecycle transitions
  `pending → encoded → verified` (+ `stale / failed / missing / skipped`)
- **Operations tooling** — `doctor` (fsck + `--fix` repairs), `backup`
  (integrity-checked, retained), `gc` (retention), `selftest` (hermetic
  15-check acceptance suite)
- **Observability** — per-run logs, `heartbeat.json`, `status --json`,
  JSON reports, CSV manifests
- **Efficient** — bounded worker pool sized to the machine; single-threaded
  encoder children (no oversubscription); deterministic sampling; empirical
  `tune` harness for encoder settings

## Requirements

- Python ≥ 3.11 (stdlib only)
- `cjxl` / `djxl` (libjxl — [build from source][libjxl] for best results;
  see [docs/tuning.md](docs/tuning.md) for measured version differences)
- Linux (uses `flock`, `/proc`)

## Install

```bash
git clone https://github.com/IamCoder18/jxl-pipeline.git ~/apps/jxl-pipeline
# obtain cjxl/djxl, e.g. your distro package or a source build:
#   sudo apt install libjxl-tools        # or build from github.com/libjxl/libjxl
```

## Quick start

```bash
cd ~
python3 apps/jxl-pipeline/jxl_pipeline.py scan   --src photos/Camera --dst photos/Camera-jxl
python3 apps/jxl-pipeline/jxl_pipeline.py run    --src photos/Camera --dst photos/Camera-jxl \
        --effort 9 --encoder-arg=--brotli_effort=11
python3 apps/jxl-pipeline/jxl_pipeline.py report --json report.json --csv manifest.csv
```

`run` = `scan` + `convert` + `verify` + status + JSON report. It is
interrupt-safe: Ctrl-C, SIGTERM or a reboot leave consistent state, and
re-running the same command resumes exactly where it stopped.

**Originals are never modified.** The pipeline only reads the source
directory; outputs are written atomically to the destination folder with
timestamps mirrored from the originals.

## Commands

| command    | purpose |
|------------|---------|
| `scan`     | enumerate sources into the state DB (size/mtime baseline) |
| `tune`     | benchmark encoder-setting grids on a deterministic sample |
| `convert`  | encode pending/stale sources (resumable) |
| `verify`   | independently re-verify outputs by round-trip (resumable) |
| `run`      | `scan` + `convert` + `verify` + status + JSON report |
| `status`   | lifecycle counts, lock state (`--json` for monitoring) |
| `report`   | JSON summary + CSV manifest export |
| `doctor`   | consistency checks (fsck), `--fix` repairs, `--deep` hashing |
| `backup`   | integrity-checked DB backup with retention |
| `gc`       | retention cleanup (tmp / logs / backups / tune artifacts) |
| `selftest` | hermetic end-to-end acceptance suite (15 checks) |

Run `jxl_pipeline.py <command> --help` for all options. Common highlights:
`--sample N --seed S` (deterministic pilot subsets), `--limit N`
(scheduler-friendly batches), `--workers N`, `--dry-run`, `--config file.toml`.

## State location

Runtime state lives in a dedicated **state directory** (DB, logs, lock,
backups, heartbeat, temp), resolved by precedence
([XDG Base Directory spec][xdg]):

1. `--state-dir PATH` (explicit)
2. `$JXL_PIPELINE_STATE_DIR`
3. `$XDG_STATE_HOME/jxl-pipeline` — i.e. `~/.local/state/jxl-pipeline`
   by default
4. legacy `./jxl-pipeline/state` — only if it already exists (smooth
   migration for pre-2.1 deployments; a deprecation note is printed)

New deployments get the XDG path automatically. To migrate an existing
deployment: stop all runs, then
`mv jxl-pipeline/state ~/.local/state/jxl-pipeline`. State is *data* — it is
never part of the git repository.

Contents of the state directory:

```
state/
  pipeline.db              SQLite state store (WAL) — full lifecycle per file
  pipeline.lock            singleton lock (flock, stale-lock detection)
  heartbeat.json           live progress for external monitoring
  logs/
    run-<id>.log           human-readable log of each run
    audit.jsonl            hash-chained, tamper-evident audit stream
  backups/                 timestamped, integrity-checked DB backups
  reports/                 per-run JSON summaries (written by `run`)
  tmp/                     scratch for atomic writes (safe to delete)
  tune/                    tuning results (results-*.json)
```

[xdg]: https://specifications.freedesktop.org/basedir-spec/latest/

## Configuration

All options are CLI flags; a TOML file can supply defaults (`--config`,
CLI flags win):

```toml
# pipeline.toml
src = "photos/Camera"
dst = "photos/Camera-jxl"
state_dir = "jxl-pipeline/state"
effort = 9
workers = 6
encoder = "/opt/libjxl/bin/cjxl"
decoder = "/opt/libjxl/bin/djxl"
```

Unknown keys are rejected. See `--help` for the full key list.

## Recommended encoder settings

Measured optimal for lossless JPEG recompression (see
[docs/tuning.md](docs/tuning.md) for the full study):

```
cjxl -e 9 -d 0 --lossless_jpeg=1 --brotli_effort=11 --num_threads=1 --quiet
```

Pass via the pipeline as:

```bash
--effort 9 --encoder-arg=--brotli_effort=11
```

(`--num_threads=1`, `-d 0`, `--lossless_jpeg=1`, `--quiet` are added
automatically.)

## Monitoring during a run

- `status` / `status --json` — read-only, safe to run while a batch is active
- `state/heartbeat.json` — live `done/total/rate/eta` for external monitors
- `state/logs/run-<id>.log` and `state/logs/audit.jsonl` — human log and
  machine-readable hash-chained audit stream

## Testing

```bash
python3 jxl_pipeline.py selftest            # hermetic, uses fixtures/
python3 jxl_pipeline.py selftest --keep     # keep the sandbox for debugging
```

The suite covers encode/verify, failure taxonomy, bit-rot detection and
repair, stale-source re-encode, state-machine guards, lock exclusivity, the
audit hash chain, `doctor`, and `report`. CI should gate on `selftest`.

## Documentation

- [docs/architecture.md](docs/architecture.md) — design, state machine,
  reliability mechanisms
- [docs/runbook.md](docs/runbook.md) — operational procedures (symptom → action)
- [docs/tuning.md](docs/tuning.md) — measured encoder optimization study

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). Security reports: [SECURITY.md](SECURITY.md).

## License

[MIT](LICENSE)
