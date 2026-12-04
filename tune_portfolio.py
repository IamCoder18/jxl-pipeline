#!/usr/bin/env python3
"""
tune_portfolio.py — per-image encoder-effort portfolio experiment.

Encodes the pipeline's deterministic sample at several effort levels and
records per-image output sizes, then measures how much a "best-of" portfolio
(min over efforts per image) would save versus any single effort.

Delegates all correctness-critical behaviour to jxl_pipeline helpers; this is
an analysis tool only (writes into state/portfolio/, never touches real output).
"""
from __future__ import annotations

import json
import shutil
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import jxl_pipeline as jp  # noqa: E402

SRC = Path("/home/aarav/phone-import/Camera")
STATE = Path("/home/aarav/jxl-pipeline/state")
OUT = STATE / "portfolio"
DB_PATH = STATE / "pipeline.db"
ENCODER = sys.argv[1] if len(sys.argv) > 1 else "/home/aarav/jxl-build/bin/cjxl"
EFFORTS = [int(x) for x in (sys.argv[2].split(",") if len(sys.argv) > 2 else ["5", "7", "8", "9", "10"])]
SEED = 20261202
SAMPLE_N = 100
WORKERS = 6


def sample_names():
    import sqlite3
    conn = sqlite3.connect(DB_PATH)
    names = [r[0] for r in conn.execute("SELECT name FROM files")]
    conn.close()
    ranked = sorted(names, key=lambda n: __import__("hashlib").sha256(
        f"{SEED}:{n}".encode()).digest())
    return sorted(ranked[:SAMPLE_N])


def encode_all(effort: int, names: list) -> dict:
    outdir = OUT / f"e{effort}" / "artifacts"
    shutil.rmtree(outdir, ignore_errors=True)
    outdir.mkdir(parents=True, exist_ok=True)
    sizes = {}
    walls = {}
    lock = __import__("threading").Lock()

    def one(name):
        tmp = outdir / (name + ".jxl")
        t0 = time.monotonic()
        jp.run_checked([ENCODER, str(SRC / name), str(tmp),
                        "-e", str(effort), "-d", "0", "--lossless_jpeg=1",
                        "--brotli_effort=11", "--num_threads=1", "--quiet"],
                       600, f"e{effort}")
        el = time.monotonic() - t0
        with lock:
            sizes[name] = tmp.stat().st_size
            walls[name] = el

    with ThreadPoolExecutor(max_workers=WORKERS) as pool:
        list(pool.map(one, names))
    return {"sizes": sizes, "walls": walls}


def main():
    names = sample_names()
    print(f"sample={len(names)} efforts={EFFORTS} encoder={ENCODER}")
    per = {}
    for e in EFFORTS:
        t0 = time.monotonic()
        r = encode_all(e, names)
        per[e] = r
        tot = sum(r["sizes"].values())
        print(f"e{e}: total={tot:,} bytes  wall={time.monotonic()-t0:.1f}s")
        (OUT / f"e{e}.json").write_text(json.dumps(r), encoding="utf-8")

    # Analysis: single efforts, then portfolios.
    print("\n== single efforts ==")
    base = {}
    for e in EFFORTS:
        base[e] = sum(per[e]["sizes"][n] for n in names)
    best_single = min(base, key=base.get)
    for e in EFFORTS:
        print(f"  e{e:<2}: {base[e]:,}  ({(base[e]/base[best_single]-1)*100:+.4f}% vs best single)")

    print("\n== portfolios (min size per image) ==")
    import itertools
    for r in (2, 3):
        for combo in itertools.combinations(EFFORTS, r):
            tot = sum(min(per[e]["sizes"][n] for e in combo) for n in names)
            gain = (1 - tot / base[best_single]) * 100
            # cost: sum of effort encode times per image (worst case all tried)
            cost = sum(sum(per[e]["walls"][n] for n in names) / len(names) for e in combo)
            wins = {e: 0 for e in combo}
            for n in names:
                w = min(combo, key=lambda e: per[e]["sizes"][n])
                wins[w] += 1
            print(f"  {combo}: total={tot:,}  gain vs best single={gain:+.4f}%  "
                  f"mean cost={cost:.1f}s/img  wins={wins}")

    # Where do wins come from? per-image margin distribution for e7 vs e9 vs e10
    print("\n== e9 vs e10 per-image (e10 wins where e10 < e9) ==")
    if 9 in per and 10 in per:
        w = [(n, per[10]["sizes"][n] - per[9]["sizes"][n]) for n in names]
        wins10 = [x for x in w if x[1] < 0]
        wins9 = [x for x in w if x[1] > 0]
        print(f"  e10 wins on {len(wins10)} images, total saving {sum(-d for _, d in wins10):,} bytes")
        print(f"  e9  wins on {len(wins9)} images, total saving {sum(d for _, d in wins9):,} bytes")
    if 7 in per and 9 in per:
        w = [(n, per[7]["sizes"][n] - per[9]["sizes"][n]) for n in names]
        wins7 = [x for x in w if x[1] < 0]
        print(f"  e7 wins on {len(wins7)} images vs e9, total saving {sum(-d for _, d in wins7):,} bytes")

    shutil.rmtree(OUT, ignore_errors=True) if False else None  # keep artifacts for follow-ups
    print(f"\nartifacts kept in {OUT}")


if __name__ == "__main__":
    main()
