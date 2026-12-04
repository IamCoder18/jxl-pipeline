# Security Policy

## Scope

`jxl-pipeline` processes untrusted *file inputs* (JPEG images) by invoking
external encoder/decoder binaries on them. It is designed to be run locally
on data you own; it is not a network service.

## Supported versions

| version | supported |
|---|---|
| 2.x | yes |
| 1.x | security fixes only |

## Reporting a vulnerability

Please report privately via the repository's security advisory feature (or
directly to the maintainer if the repo is local-only). Include a minimal
reproduction that does **not** contain private images. You will receive an
acknowledgement within 72 hours.

## Security posture / design notes

- **No third-party Python dependencies** — attack surface is the Python
  stdlib plus `cjxl`/`djxl`.
- **No shell interpolation** — all subprocess invocations use argument
  lists; file names are never passed through a shell.
- **Input validation** — JPEG magic-byte gate before invoking the encoder;
  per-file timeouts bound the blast radius of malicious inputs; encoder and
  decoder failures are contained per file and never abort the batch.
- **Path safety** — outputs are derived from directory listings of a single
  source directory; names that cannot round-trip through UTF-8 are rejected;
  output-name collisions are refused rather than silently overwritten.
- **Atomic, durable writes** — outputs are written to a private tmp
  directory, fsync'd, and atomically renamed; partial outputs are never
  visible under final names.
- **Tamper-evident audit** — the audit log is a SHA-256 hash chain detectable
  by `doctor`; treat `backup` snapshots as the integrity root for the DB.
- **Privileges** — the pipeline needs no elevated privileges and makes no
  network connections. Run it as an unprivileged user.

## Hardening recommendations

- Keep `libjxl` current — image codecs are a high-value attack target.
- Run `selftest` after upgrades and `doctor --deep` periodically.
- Keep `backups/` on separate storage from the working state.
