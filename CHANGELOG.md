# Changelog

All notable changes to this project are documented here.
Format: [Keep a Changelog](https://keepachangelog.com/); versioning: [SemVer](https://semver.org/).

## [2.1.1] - 2026-12-04

### Changed
- Documentation: describe the project by its actual features instead of
  "enterprise" branding (no functional changes; such claims would require a
  formal hardening/review process this project has not undergone).

## [2.1.0] - 2026-12-04

### Changed
- **State directory now follows the XDG Base Directory spec.** Default is
  `$XDG_STATE_HOME/jxl-pipeline` (`~/.local/state/jxl-pipeline`) instead of
  a `jxl-pipeline/state` folder in the current directory. Precedence:
  `--state-dir` → `$JXL_PIPELINE_STATE_DIR` → `$XDG_STATE_HOME/jxl-pipeline`
  → pre-existing legacy `./jxl-pipeline/state` (kept as a fallback with a
  deprecation note so existing deployments and in-flight runs keep working)
  → create the XDG path.

## [2.0.0] - 2026-12-04

Reliability and operations hardening release.

### Added
- Versioned SQLite schema migrations (`MIGRATIONS`, transactional, with
  newer-DB refusal and restore hint); schema v3 adds per-file `ver_decoder`
  provenance
- `doctor` command: fsck-style checks (DB integrity, disk space, lock state,
  audit chain, orphan/missing/drifting artifacts, tmp leftovers, failed
  files) with `--fix` repairs and `--deep` hash auditing
- `backup` command: `VACUUM INTO` snapshots, integrity-checked before
  success is declared, with retention
- `gc` command: retention cleanup for tmp / run logs / backups / tune
  artifacts (honors `--dry-run`)
- `selftest` command: hermetic 15-check end-to-end acceptance suite using
  bundled `fixtures/` (incl. corrupt and non-image inputs), covering
  bit-rot detection/repair, stale-source re-encode, state-machine guards,
  lock exclusivity, audit chain, doctor and report
- Tamper-evident audit log: SHA-256 hash chain with cross-process
  serialization (flock); `doctor` verifies the chain end-to-end and excludes
  legacy pre-chain records with an explicit note
- State-machine transition guards (`ALLOWED_TRANSITIONS`); illegal
  transitions raise `StateError`
- Preflight checks: source presence, tool resolution, free-disk threshold
  (`--min-free-disk`)
- Monitoring: `heartbeat.json` (live rate/ETA), `status --json`,
  `doctor --json`
- TOML configuration file support (`--config`, unknown keys rejected)
- `--limit N` for scheduler-friendly incremental batches
- `--version` flag; decoder version recorded in run metadata and per-file
  verification provenance
- Read-only commands (`status`, `report`, `doctor` without `--fix`,
  `backup`) run without the exclusive lock, enabling monitoring during long
  batches
- Stale-lock detection and self-aware lock reporting

### Changed
- `convert` now reports inline verification results in its summary
- Full operational documentation: README, architecture, runbook, tuning study

## [1.0.0] - 2026-12-03

Initial release.

### Added
- Lossless JPEG → JPEG XL batch conversion with byte-exact reconstruction
  verification (SHA-256 round-trip per file)
- SQLite WAL state store; resumable `scan` / `convert` / `verify` / `run`
- Atomic durable output writes, process singleton lock, retry policy with
  exponential backoff, per-file timeouts, graceful SIGINT/SIGTERM shutdown
- Parallel worker pool with single-threaded encoder children
- Deterministic sampling (`--sample`/`--seed`), `tune` encoder-settings
  benchmark harness
- `status` and `report` (JSON summary + CSV manifest)
- Per-run logs and JSONL audit stream
