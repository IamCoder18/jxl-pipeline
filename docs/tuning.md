# Encoder tuning study

All measurements on a **deterministic random sample of 100 JPEGs** from a
13,383-file, 42.8 GiB phone-photo corpus (seed 20261202), 6 ARM64 cores,
every candidate output **round-trip verified byte-exact** before its size was
counted. Raw result JSONs: `state/tune/results-*.json`.

## Final configuration

```
cjxl -e 9 -d 0 --lossless_jpeg=1 --brotli_effort=11 --num_threads=1 --quiet
```

Pipeline invocation: `--effort 9 --encoder-arg=--brotli_effort=11`.
(`-d 0 --lossless_jpeg=1 --num_threads=1 --quiet` are added automatically.)

## Results

| config | encoder | total bytes (100 img) | wall (100 img, 6 workers) |
|---|---|---|---|
| `-e 9 --brotli_effort=11` | libjxl 0.13.0 | **270,784,251** | ~296 s |
| `-e 9 --brotli_effort=11` | libjxl 0.14.0-dev (main) | 270,784,136 | ~300 s |
| `-e 9` | libjxl 0.13.0 | 270,965,113 | ~291 s |
| `-e 10 --brotli_effort=11` | libjxl 0.13.0 | 270,945,586 | ~364 s |
| `-e 8 --brotli_effort=11` | libjxl 0.13.0 | 270,952,634 | ~44 s |
| `-e 7` | libjxl 0.13.0 | 271,421,562 | ~21 s |
| `-e 9` | libjxl 0.7.0 (apt) | 271,062,132 | ~410 s |

Corpus-level projection (13,383 files): ≈ 33.75 GiB output from 42.83 GiB
(~20 % saved) at `-e 9`; wall-time tiers on 6 cores: `-e 9` ≈ 11 h ·
`-e 8` ≈ 1.6 h (+0.06 %) · `-e 7` ≈ 1 h (+0.17 %).

## What was searched

| avenue | outcome |
|---|---|
| Encoder version | 0.7.0 → 0.13.0 = the real jump (smaller **and** faster at every effort). 0.14.0-dev is within 115 B of 0.13.0 on 270 MB (0.00004 %, noise) → stay on the stable release |
| Effort 3/5/7/8/9/10 | e9 smallest; e10 non-monotonic (worse than e9 on **every** sample image); e5≡e7 plateau |
| `--brotli_effort` | 9 → 11 saves ~0.07 % (it compresses the jbrd reconstruction box) |
| `--jpeg_reconstruction_lfs` | 0/default identical; **1 rejected** — saves 100 B / 270 MB but older decoders refuse the flag's LF-smoothing on non-444 subsampled JPEGs ("Non-444 chroma subsampling is not allowed when adaptive DC smoothing is enabled") |
| `--buffering`, `--patches/--dots` | byte-identical output (no effect on the recompression path) |
| Per-image best-of efforts (portfolios) | dead end: optimum `(e5,e8,e9)` gains +0.002 % for +25 % encode cost; e9 alone wins 94/100, e10 wins 0/100 |

**Remaining improvement space: < 0.001 %.** The search is converged; the only
practical lever left is choosing a wall-time tier (e7/e8) over minimum size.

## Compatibility

Cross-version decoding of final-config outputs (verified empirically on the
sample corpus and on 4:2:0 / 4:4:4 / progressive / grayscale fixtures):

| output produced by | djxl 0.7 | djxl 0.13 |
|---|---|---|
| 0.13 final config | ✅ byte-exact | ✅ byte-exact |
| 0.13 + `--jpeg_reconstruction_lfs=1` | ❌ decode failure | ✅ byte-exact |

This is why `lfs=1` is not used despite its (noise-level) size advantage.

## Reproducing

```bash
python3 jxl_pipeline.py scan --src <SRC> --dst <DST> --state-dir <STATE>
python3 jxl_pipeline.py tune --sample 100 --workers 6 \
  --encoder /path/to/cjxl --decoder /path/to/djxl \
  --grid "@e9b11 -e 9 -d 0 --lossless_jpeg=1 --brotli_effort=11; \
          @e7b11 -e 7 -d 0 --lossless_jpeg=1 --brotli_effort=11"
```

`tune` disqualifies any config whose output is not byte-exact, regardless of
size. Per-image portfolio analysis: `tune_portfolio.py`.
