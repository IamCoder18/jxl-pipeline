# Contributing to jxl-pipeline

Thanks for your interest in contributing. This tool guards irreplaceable
photo archives — **correctness and data safety come before everything else.**

## Ground rules

1. **Never weaken the lossless guarantee.** Any change must preserve
   byte-exact JPEG reconstruction. If you touch the encode/verify path, the
   full `selftest` suite must pass and you should add coverage for your change.
2. **Originals are sacred.** The pipeline must never write to, move, or
   timestomp anything in the source directory. There are no exceptions.
3. **State must stay consistent and resumable.** Every command must be safe
   to interrupt at any point (SIGKILL included) and re-run.
4. **Stdlib only.** No third-party Python dependencies. State is SQLite via
   stdlib; no services, no Docker.

## Development setup

```bash
git clone https://github.com/IamCoder18/jxl-pipeline.git && cd jxl-pipeline
python3 -m py_compile jxl_pipeline.py
python3 jxl_pipeline.py selftest
```

`selftest` is hermetic (uses `fixtures/`, writes to a throwaway sandbox) and
must pass 15/15 before and after your change.

## Making changes

- Keep the single-file design (`jxl_pipeline.py`); it is deliberate — the
  whole tool must remain trivially deployable and auditable.
- Match the existing style: type hints on public functions, docstrings that
  state invariants (not just behavior), explicit error taxonomy
  (`ConfigError` / `StateError` / `PermanentError` / `TransientError`).
- New state must go through **versioned migrations** (`MIGRATIONS` dict),
  never ad-hoc schema edits. Bump `SCHEMA_VERSION`.
- New lifecycle states or transitions must be added to
  `ALLOWED_TRANSITIONS` explicitly.
- New commands belong in the `cmd_*` function convention and must honor
  `--dry-run` where they mutate anything.
- Update docs (`README.md`, `docs/`) in the same change.

## Testing checklist

- [ ] `python3 jxl_pipeline.py selftest` passes 15/15
- [ ] `python3 -m py_compile jxl_pipeline.py` clean
- [ ] New behavior is covered by a selftest check or a documented manual test
- [ ] Docs and `CHANGELOG.md` updated
- [ ] No writes to the source directory anywhere in the diff

## Commit style

- Imperative subject line, ≤ 72 chars, scoped prefix when helpful
  (`db:`, `verify:`, `doctor:`, `docs:`).
- Explain *why* in the body when the change touches reliability, state, or
  the verification path.

## Reporting bugs

Include: pipeline version (`jxl_pipeline.py --version`), encoder/decoder
versions, the command you ran, relevant `state/logs/run-<id>.log` excerpts,
and whether `doctor` reports anything. Never attach private photos; manifests
and logs may contain file names — redact as needed.

## License

By contributing you agree that your contributions are licensed under the
[MIT License](LICENSE).
