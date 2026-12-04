# Runbook

Operational procedures for `jxl-pipeline`. Read-only commands (`status`,
`report`, `doctor` without `--fix`, `backup`) are safe to run **while a batch
is active**; anything else waits for the batch (the singleton lock will tell
you who holds it).

## Standard batch

```bash
python3 jxl_pipeline.py run --src <SRC> --dst <DST> --effort 9 \
        --encoder-arg=--brotli_effort=11
```

Interrupt-safe at any point (Ctrl-C, SIGTERM, reboot, power loss). Re-run the
identical command to resume.

## Monitoring

```bash
python3 jxl_pipeline.py status --json    # machine-readable
cat state/heartbeat.json                 # done/total/rate/eta
tail -f state/logs/run-<id>.log
```

Suggested alerts:
- `heartbeat.json` `ts` older than 5 min while a run is active → stalled run
- `status --json` `.failures_total` growing → investigate errors
- output volume free space < 2× expected remaining output

## Symptom → action

| symptom | action |
|---|---|
| run interrupted (Ctrl-C / SIGTERM / reboot) | re-run the same command; state is consistent and resumable |
| `error: another pipeline instance holds …` | a run is active (message shows PID + command). If that PID is dead, retry — flock is kernel-released on process death, so wedging cannot occur |
| files in `failed` | `status` lists the recorded errors. Corrupt inputs are permanent by design; re-check the source file. Otherwise `convert --force --sample N` (or `--limit`) retries |
| suspected bit-rot / disk errors | `doctor --deep --fix` → damaged files become `stale` → `convert` re-encodes → `verify` re-checks |
| sources modified / added / removed | `run` (or `scan`) detects via size+mtime; changed files become `stale` and are re-encoded; removed become `missing` |
| disk filling up | `gc` (tmp/logs/backups retention), then `doctor` to confirm headroom |
| before/after risky operations, or on a schedule | `backup --keep N` (integrity-checked snapshots in `state/backups/`) |
| `doctor` reports `orphan_artifacts` | `.jxl` files without DB records (e.g. from a wiped DB). Re-`scan` + `convert --force` to adopt/rebuild, or delete the orphans if superseded |
| `doctor` reports `artifact_hash_drift` | run with `--fix` to queue repairs; consider hardware checks (RAM/NVMe) |
| verify fails right after a decoder upgrade | verify with a decoder that matches the encoder generation — older decoders may reject newer files (see docs/tuning.md compatibility notes) |
| DB corrupted / lost | restore newest `state/backups/pipeline-*.db` → `pipeline.db`, then `doctor`, then `run` to rebuild anything missing (outputs are re-verifiable from originals) |
| upgrading the pipeline | `selftest` must pass 15/15 on the new version before resuming production batches |
| schema error "newer than this pipeline" | DB written by a newer version — upgrade the pipeline or restore an older backup; never edit schema by hand |

## Scheduled operation (cron example)

```bash
# nightly incremental batch: at most 2000 files per invocation
0 22 * * * cd ~ && python3 apps/jxl-pipeline/jxl_pipeline.py run \
  --src photos/Camera --dst photos/Camera-jxl --limit 2000 \
  --effort 9 --encoder-arg=--brotli_effort=11 \
  >> apps/jxl-pipeline/cron.log 2>&1
```

Weekly hygiene:

```bash
0 3 * * 0  python3 apps/jxl-pipeline/jxl_pipeline.py backup --keep 8
0 4 * * 0  python3 apps/jxl-pipeline/jxl_pipeline.py gc --keep-logs 30
0 5 * * 0  python3 apps/jxl-pipeline/jxl_pipeline.py doctor --deep
```

## Exit codes

| code | meaning |
|---|---|
| 0 | success / healthy |
| 1 | completed with per-file failures, or `doctor` warnings |
| 2 | configuration / lock / environment error, or `doctor` errors |
| 130 | interrupted (state consistent, resumable) |

## Disaster recovery

1. Originals are never modified — the source directory is always the
   ultimate recovery source.
2. `state/backups/` holds integrity-checked DB snapshots.
3. Worst case, delete `pipeline.db*` and re-`scan`: every output is
   re-verifiable against its original, and `verify --force` re-certifies the
   whole output set without re-encoding.
