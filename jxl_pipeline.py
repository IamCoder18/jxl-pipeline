#!/usr/bin/env python3
"""
jxl_pipeline.py — enterprise-grade lossless JPEG → JPEG XL batch pipeline.

Design goals
------------
* Lossless by construction: libjxl lossless JPEG recompression (jbrd). The
  decoder reconstructs the *byte-identical* original JPEG, metadata included.
  Every file is round-trip verified via SHA-256 before being marked verified.
* Resumable + self-healing: all state in a single-file SQLite DB (stdlib
  sqlite3, WAL — no services, no Docker, no external dependencies). Re-runs
  skip completed work, re-queue stale work (modified sources, changed
  settings, bit-rot) and repair it.
* Enterprise reliability: versioned schema migrations, atomic durable writes,
  singleton locking with stale-lock detection, retries with backoff, per-file
  timeouts, graceful shutdown, state-machine transition guards, preflight
  checks, hash-chained tamper-evident audit log, monitoring heartbeat, and
  fsck-style `doctor`, `backup`, `gc` and `selftest` operations.

Subcommands
-----------
  scan     enumerate sources and record baseline state
  tune     benchmark encoder setting grids on a deterministic sample
  convert  encode pending/stale sources to .jxl (resumable)
  verify   round-trip verify outputs against original bytes (resumable)
  run      scan + convert + verify + report
  status   print current pipeline status
  report   print/export a full report (JSON/CSV manifest)
  doctor   consistency/fsck checks with optional --fix repairs
  backup   integrity-checked DB backup with retention
  gc       retention cleanup (tmp/logs/backups/tune artifacts)
  selftest hermetic end-to-end acceptance suite (uses fixtures/)

Exit codes
----------
  0 success/healthy · 1 completed with failures / doctor warnings ·
  2 configuration, lock, or doctor errors · 130 interrupted (resumable)
"""

from __future__ import annotations

import argparse
import contextlib
import csv
import dataclasses
import fcntl
import hashlib
import json
import logging
import os
import re
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

__version__ = "2.1.0"
APP_NAME = "jxl-pipeline"
LOG = logging.getLogger("jxl")

EXIT_OK = 0
EXIT_FAILURES = 1
EXIT_CONFIG = 2
EXIT_INTERRUPT = 130

# File lifecycle states
ST_PENDING = "pending"      # known, not yet encoded
ST_ENCODED = "encoded"      # .jxl written and hashed, not yet verified
ST_VERIFIED = "verified"    # round-trip reconstruction matched original bytes
ST_FAILED = "failed"        # exhausted retries or permanent error
ST_STALE = "stale"          # source/settings/artifact changed; needs re-encode
ST_MISSING = "missing"      # source disappeared after being scanned
ST_SKIPPED = "skipped"      # excluded (e.g. output-name collision)

ENCODABLE_STATES = (ST_PENDING, ST_STALE)
ALL_STATES = (ST_PENDING, ST_ENCODED, ST_VERIFIED, ST_FAILED, ST_STALE,
              ST_MISSING, ST_SKIPPED)

# State machine: allowed status transitions. Guards against logic bugs and
# concurrent corruption; every transition is also recorded in the audit log.
ALLOWED_TRANSITIONS = {
    ST_PENDING:  {ST_ENCODED, ST_STALE, ST_FAILED, ST_SKIPPED, ST_MISSING},
    ST_ENCODED:  {ST_VERIFIED, ST_ENCODED, ST_FAILED, ST_STALE, ST_MISSING},
    ST_VERIFIED: {ST_VERIFIED, ST_ENCODED, ST_STALE, ST_MISSING},  # force / repair
    ST_STALE:    {ST_PENDING, ST_ENCODED, ST_FAILED, ST_SKIPPED, ST_MISSING},
    ST_FAILED:   {ST_PENDING, ST_ENCODED, ST_STALE, ST_SKIPPED, ST_MISSING},
    ST_MISSING:  {ST_PENDING, ST_STALE},
    ST_SKIPPED:  {ST_PENDING, ST_STALE},
}

CHUNK = 1 << 20  # 1 MiB hashing/IO chunk
SCHEMA_VERSION = 3

# Versioned schema migrations: version -> DDL/DML statements. Applied in
# order inside a transaction; recorded in meta('schema_version').
MIGRATIONS = {
    1: [
        """CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT)""",
        """CREATE TABLE IF NOT EXISTS files (
             id INTEGER PRIMARY KEY,
             name TEXT NOT NULL UNIQUE,
             src_size INTEGER,
             src_mtime_ns INTEGER,
             src_sha256 TEXT,
             jxl_size INTEGER,
             jxl_sha256 TEXT,
             status TEXT NOT NULL DEFAULT 'pending',
             attempts INTEGER NOT NULL DEFAULT 0,
             error TEXT,
             enc_ms INTEGER,
             ver_ms INTEGER,
             enc_settings TEXT,
             encoded_at TEXT,
             verified_at TEXT,
             updated_at TEXT NOT NULL
           )""",
        """CREATE TABLE IF NOT EXISTS events (
             id INTEGER PRIMARY KEY,
             ts TEXT NOT NULL,
             run_id TEXT, level TEXT, file TEXT, status TEXT,
             message TEXT, data TEXT
           )""",
        """CREATE TABLE IF NOT EXISTS runs (
             run_id TEXT PRIMARY KEY,
             started_at TEXT, finished_at TEXT, mode TEXT,
             settings TEXT, encoder_version TEXT, host TEXT, pid INTEGER,
             exit_status TEXT, summary TEXT
           )""",
    ],
    2: [
        "CREATE INDEX IF NOT EXISTS idx_files_status ON files(status)",
    ],
    3: [
        "ALTER TABLE files ADD COLUMN ver_decoder TEXT",
    ],
}


class PipelineError(Exception):
    """Base class for pipeline errors."""


class ConfigError(PipelineError):
    """Bad configuration / environment; refuse to run."""


class StateError(PipelineError):
    """Illegal state-machine transition (logic bug guard)."""


class PermanentError(Exception):
    """Not retryable (bad input, deterministic failure)."""


class TransientError(Exception):
    """Retryable (spawn failure, timeout, IO hiccup)."""


def utcnow() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def out_name(src_name: str) -> str:
    """Deterministic .jxl output name for a source file name."""
    return os.path.splitext(src_name)[0] + ".jxl"


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

CONFIG_KEYS = {
    "src", "dst", "state_dir", "encoder", "decoder", "effort", "workers",
    "retries", "timeout", "extensions", "sample", "seed", "no_verify",
    "force", "dry_run", "verbose", "quiet", "progress_interval",
    "min_free_disk", "limit",
}

STATE_DIR_SLUG = "jxl-pipeline"


def resolve_state_dir(cli_value: str | None) -> Path:
    """Resolve the state directory per precedence:

    1. explicit --state-dir
    2. $JXL_PIPELINE_STATE_DIR
    3. $XDG_STATE_HOME/jxl-pipeline  (XDG Base Directory spec;
       default ~/.local/state/jxl-pipeline)
    4. legacy ./jxl-pipeline/state, only if it already exists (smooth
       migration for pre-XDG deployments; a deprecation note is printed)
    5. create $XDG_STATE_HOME/jxl-pipeline
    """
    if cli_value:
        return Path(cli_value).expanduser()
    env = os.environ.get("JXL_PIPELINE_STATE_DIR")
    if env:
        return Path(env).expanduser()
    xdg = os.environ.get("XDG_STATE_HOME")
    base = Path(xdg).expanduser() if xdg else Path.home() / ".local" / "state"
    xdg_dir = base / STATE_DIR_SLUG
    if xdg_dir.exists():
        return xdg_dir
    legacy = Path.cwd() / STATE_DIR_SLUG / "state"
    if legacy.exists():
        print(f"note: using legacy state dir {legacy}; consider moving it to "
              f"{xdg_dir}", file=sys.stderr)
        return legacy
    return xdg_dir


@dataclasses.dataclass
class Config:
    src: Path
    dst: Path
    state_dir: Path
    db_path: Path
    lock_path: Path
    log_dir: Path
    tmp_dir: Path
    backup_dir: Path
    report_dir: Path

    encoder: str
    decoder: str
    encoder_args: list
    decoder_args: list
    effort: int

    workers: int
    retries: int
    timeout_enc: float
    timeout_dec: float
    extensions: tuple

    verify: bool
    force: bool
    dry_run: bool
    sample: int
    seed: int
    limit: int
    min_free_disk: int
    progress_interval: float

    encoder_version: str = ""
    decoder_version: str = ""

    @classmethod
    def from_args(cls, a) -> "Config":
        try:
            src = Path(a.src).expanduser().resolve()
            dst = Path(a.dst).expanduser().resolve()
            state_dir = resolve_state_dir(a.state_dir).resolve()
        except OSError as e:
            raise ConfigError(f"bad path configuration: {e}")
        exts = tuple("." + e.strip().lower().lstrip(".")
                     for e in a.extensions.split(",") if e.strip())
        if not exts:
            raise ConfigError("--extensions must name at least one extension")
        if not (1 <= a.effort <= 10):
            raise ConfigError("--effort must be in 1..10")
        cfg = cls(
            src=src, dst=dst, state_dir=state_dir,
            db_path=state_dir / "pipeline.db",
            lock_path=state_dir / "pipeline.lock",
            log_dir=state_dir / "logs",
            tmp_dir=state_dir / "tmp",
            backup_dir=state_dir / "backups",
            report_dir=state_dir / "reports",
            encoder=a.encoder, decoder=a.decoder,
            encoder_args=list(a.encoder_arg), decoder_args=list(a.decoder_arg),
            effort=a.effort,
            workers=max(1, a.workers or os.cpu_count() or 4),
            retries=max(1, a.retries),
            timeout_enc=a.timeout, timeout_dec=a.timeout,
            extensions=exts,
            verify=not a.no_verify, force=a.force, dry_run=a.dry_run,
            sample=a.sample, seed=a.seed, limit=max(0, a.limit),
            min_free_disk=a.min_free_disk,
            progress_interval=a.progress_interval,
        )
        if not cfg.dry_run:
            for d in (cfg.state_dir, cfg.dst, cfg.tmp_dir, cfg.log_dir):
                d.mkdir(parents=True, exist_ok=True)
        return cfg

    def effective_encoder_args(self) -> list:
        """Args used for every production encode: lossless JPEG recompression,
        single-threaded children (the pool provides the parallelism)."""
        return ["-e", str(self.effort), "-d", "0", "--lossless_jpeg=1",
                "--num_threads=1", "--quiet", *self.encoder_args]

    def settings_fingerprint(self) -> str:
        blob = json.dumps({
            "encoder": self.encoder,
            "encoder_version": self.encoder_version,
            "args": self.effective_encoder_args(),
        }, sort_keys=True)
        return hashlib.sha256(blob.encode()).hexdigest()[:16]

    def workset(self, names: list) -> list:
        """Deterministic random subsample of file names (stable across runs)."""
        if self.sample <= 0 or self.sample >= len(names):
            return sorted(names)
        ranked = sorted(names, key=lambda n: hashlib.sha256(
            f"{self.seed}:{n}".encode()).digest())
        return sorted(ranked[: self.sample])


def load_config_file(path: str) -> dict:
    """Load TOML config file; keys match CLI dest names (CONFIG_KEYS)."""
    try:
        import tomllib
    except ImportError:  # pragma: no cover
        raise ConfigError("TOML config requires Python >= 3.11")
    p = Path(path).expanduser()
    if not p.is_file():
        raise ConfigError(f"config file not found: {p}")
    try:
        data = tomllib.loads(p.read_text(encoding="utf-8"))
    except Exception as e:
        raise ConfigError(f"cannot parse config file {p}: {e}")
    unknown = set(data) - CONFIG_KEYS
    if unknown:
        raise ConfigError(f"unknown config keys in {p}: {sorted(unknown)}")
    return data


# ---------------------------------------------------------------------------
# SQLite state store (stdlib sqlite3, single file, no services)
# ---------------------------------------------------------------------------

class Database:
    """Thread-safe SQLite state store (WAL, one connection per thread) with
    versioned migrations and state-machine transition guards."""

    def __init__(self, path: Path):
        self.path = path
        self._local = threading.local()
        conn = self._conn()
        conn.execute("CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT)")
        self._migrate(conn)

    def _migrate(self, conn: sqlite3.Connection):
        row = conn.execute("SELECT value FROM meta WHERE key='schema_version'").fetchone()
        current = int(row[0]) if row else 0
        if current > SCHEMA_VERSION:
            raise ConfigError(
                f"database schema v{current} is newer than this pipeline (v{SCHEMA_VERSION}); "
                f"upgrade the pipeline or restore a backup")
        for version in sorted(MIGRATIONS):
            if version <= current:
                continue
            LOG.info("applying DB migration v%d", version)
            try:
                for stmt in MIGRATIONS[version]:
                    conn.execute(stmt)
                conn.execute(
                    "INSERT INTO meta(key, value) VALUES('schema_version', ?) "
                    "ON CONFLICT(key) DO UPDATE SET value=excluded.value", (str(version),))
                conn.commit()
            except sqlite3.Error as e:
                conn.rollback()
                raise ConfigError(f"DB migration v{version} failed: {e}")

    def _conn(self) -> sqlite3.Connection:
        c = getattr(self._local, "conn", None)
        if c is None:
            c = sqlite3.connect(self.path, timeout=30.0)
            c.execute("PRAGMA journal_mode=WAL")
            c.execute("PRAGMA synchronous=NORMAL")
            c.execute("PRAGMA busy_timeout=30000")
            c.row_factory = sqlite3.Row
            self._local.conn = c
        return c

    def commit(self):
        self._conn().commit()

    def integrity_check(self) -> list:
        return [r[0] for r in self._conn().execute("PRAGMA integrity_check").fetchall()]

    # -- scanning -----------------------------------------------------------
    def record_scan(self, name: str, size: int, mtime_ns: int) -> str:
        """Insert or refresh a scanned source. Returns resulting status."""
        c = self._conn()
        now = utcnow()
        row = c.execute("SELECT status, src_size, src_mtime_ns FROM files WHERE name=?",
                        (name,)).fetchone()
        if row is None:
            c.execute(
                "INSERT INTO files(name, src_size, src_mtime_ns, status, attempts, updated_at)"
                " VALUES(?,?,?,?,'0',?)",
                (name, size, mtime_ns, ST_PENDING, now))
            return ST_PENDING
        status = row["status"]
        changed = (row["src_size"] != size) or (row["src_mtime_ns"] != mtime_ns)
        if changed and status in (ST_ENCODED, ST_VERIFIED, ST_FAILED, ST_MISSING):
            status = ST_STALE
        elif changed:
            status = ST_PENDING
        self._update(name, status=status, src_size=size, src_mtime_ns=mtime_ns)
        return status

    def mark_skipped(self, name: str, error: str):
        self._update(name, status=ST_SKIPPED, error=str(error)[:2000])

    def mark_missing(self, names_seen: set) -> int:
        c = self._conn()
        rows = c.execute("SELECT name FROM files WHERE status NOT IN (?,?)",
                         (ST_MISSING, ST_SKIPPED)).fetchall()
        n = 0
        for r in rows:
            if r["name"] not in names_seen:
                self._update(r["name"], status=ST_MISSING)
                n += 1
        return n

    # -- work dispatch ------------------------------------------------------
    def fetch_workset(self, states: tuple) -> list:
        c = self._conn()
        q = f"SELECT * FROM files WHERE status IN ({','.join('?' * len(states))}) ORDER BY name"
        return [dict(r) for r in c.execute(q, states).fetchall()]

    def get(self, name: str):
        r = self._conn().execute("SELECT * FROM files WHERE name=?", (name,)).fetchone()
        return dict(r) if r else None

    def all_names(self) -> list:
        return [r["name"] for r in self._conn().execute("SELECT name FROM files ORDER BY name")]

    def total_files(self) -> int:
        return self._conn().execute("SELECT COUNT(*) FROM files").fetchone()[0]

    # -- lifecycle updates (state-machine guarded) --------------------------
    def _update(self, name: str, **kw):
        c = self._conn()
        if "status" in kw:
            row = c.execute("SELECT status FROM files WHERE name=?", (name,)).fetchone()
            old = row["status"] if row else None
            new = kw["status"]
            if old is not None and old != new and new not in ALLOWED_TRANSITIONS.get(old, set()):
                raise StateError(f"illegal transition {old} -> {new} for {name}")
        kw["updated_at"] = utcnow()
        cols = ", ".join(f"{k}=?" for k in kw)
        c.execute(f"UPDATE files SET {cols} WHERE name=?", (*kw.values(), name))

    def mark_encoded(self, name, jxl_size, jxl_sha256, src_sha256, enc_ms, settings):
        self._update(name, status=ST_ENCODED, jxl_size=jxl_size, jxl_sha256=jxl_sha256,
                     src_sha256=src_sha256, enc_ms=enc_ms, enc_settings=settings,
                     encoded_at=utcnow(), attempts=0, error=None)

    def mark_verified(self, name, ver_ms, ver_decoder=""):
        self._update(name, status=ST_VERIFIED, ver_ms=ver_ms, ver_decoder=ver_decoder,
                     verified_at=utcnow(), error=None)

    def mark_failed(self, name, error, attempts):
        self._update(name, status=ST_FAILED, attempts=attempts, error=str(error)[:2000])

    def mark_stale(self, name, error=None):
        self._update(name, status=ST_STALE, error=(str(error)[:2000] if error else None))

    def bump_attempt(self, name):
        self._conn().execute(
            "UPDATE files SET attempts=attempts+1, updated_at=? WHERE name=?",
            (utcnow(), name))

    # -- reporting ----------------------------------------------------------
    def counts(self) -> dict:
        rows = self._conn().execute(
            "SELECT status, COUNT(*) n, COALESCE(SUM(src_size),0) sb,"
            " COALESCE(SUM(jxl_size),0) jb FROM files GROUP BY status").fetchall()
        return {r["status"]: {"count": r["n"], "src_bytes": r["sb"], "jxl_bytes": r["jb"]}
                for r in rows}

    def failures(self) -> list:
        return [dict(r) for r in self._conn().execute(
            "SELECT name, attempts, error, updated_at FROM files WHERE status=? ORDER BY name",
            (ST_FAILED,)).fetchall()]

    def stats(self) -> dict:
        c = self._conn()
        agg = c.execute(
            "SELECT COUNT(*) n, COALESCE(SUM(src_size),0) sb, COALESCE(SUM(jxl_size),0) jb,"
            " COALESCE(AVG(enc_ms),0) em, COALESCE(AVG(ver_ms),0) vm FROM files"
            " WHERE status IN (?,?)", (ST_ENCODED, ST_VERIFIED)).fetchone()
        times = [r["enc_ms"] for r in c.execute(
            "SELECT enc_ms FROM files WHERE enc_ms IS NOT NULL ORDER BY enc_ms").fetchall()]

        def pct(p):
            return times[min(len(times) - 1, int(len(times) * p))] if times else 0

        return {
            "converted": agg["n"], "src_bytes": agg["sb"], "jxl_bytes": agg["jb"],
            "mean_enc_ms": int(agg["em"]), "mean_ver_ms": int(agg["vm"]),
            "p50_enc_ms": pct(0.50), "p95_enc_ms": pct(0.95), "p99_enc_ms": pct(0.99),
        }

    def run_start(self, run_id, mode, settings, encoder_version):
        self._conn().execute(
            "INSERT INTO runs(run_id, started_at, mode, settings, encoder_version, host, pid)"
            " VALUES(?,?,?,?,?,?,?)",
            (run_id, utcnow(), mode, json.dumps(settings, sort_keys=True),
             encoder_version, socket.gethostname(), os.getpid()))

    def run_finish(self, run_id, exit_status, summary):
        self._conn().execute(
            "UPDATE runs SET finished_at=?, exit_status=?, summary=? WHERE run_id=?",
            (utcnow(), exit_status, json.dumps(summary, sort_keys=True), run_id))

    def recent_runs(self, n=5):
        return [dict(r) for r in self._conn().execute(
            "SELECT run_id, mode, started_at, finished_at, exit_status FROM runs"
            " ORDER BY started_at DESC LIMIT ?", (n,)).fetchall()]


# ---------------------------------------------------------------------------
# Locking (with stale-lock detection), logging, audit chain, signals
# ---------------------------------------------------------------------------

class PipelineLock:
    """flock-based singleton lock. The kernel releases it on process death, so
    a crashed run never wedges the pipeline; holder identity is written for
    diagnostics."""

    def __init__(self, path: Path):
        self.path = path
        self.fd = None

    def __enter__(self):
        self.fd = os.open(self.path, os.O_CREAT | os.O_RDWR, 0o644)
        try:
            fcntl.flock(self.fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            holder = self._read_holder()
            raise ConfigError(
                f"another pipeline instance holds {self.path} ({holder or 'unknown'})")
        os.ftruncate(self.fd, 0)
        os.write(self.fd,
                 f"pid={os.getpid()} started={utcnow()} cmd={' '.join(sys.argv)}\n".encode())
        return self

    def _read_holder(self) -> str:
        with contextlib.suppress(OSError):
            with os.fdopen(os.dup(self.fd)) as f:
                return f.read().strip()
        return ""

    @staticmethod
    def inspect(path: Path) -> dict:
        """Report lock status without acquiring it."""
        info = {"held": False, "holder": None, "stale": False, "self": False}
        try:
            fd = os.open(path, os.O_CREAT | os.O_RDWR, 0o644)
        except OSError as e:
            info["error"] = str(e)
            return info
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            fcntl.flock(fd, fcntl.LOCK_UN)  # free; nobody holds it
        except OSError:
            info["held"] = True
            with contextlib.suppress(OSError):
                with os.fdopen(os.dup(fd)) as f:
                    info["holder"] = f.read().strip()
            m = re.search(r"pid=(\d+)", info["holder"] or "")
            if m:
                if m.group(1) == str(os.getpid()):
                    info["self"] = True
                elif not Path(f"/proc/{m.group(1)}").exists():
                    info["stale"] = True
        finally:
            os.close(fd)
        return info

    def __exit__(self, *exc):
        if self.fd is not None:
            with contextlib.suppress(OSError):
                fcntl.flock(self.fd, fcntl.LOCK_UN)
            os.close(self.fd)
        return False


class Audit:
    """Append-only JSONL audit stream with a tamper-evident hash chain: every
    record embeds the hash of its predecessor. `doctor` verifies the chain."""

    def __init__(self, path: Path, run_id: str):
        self.path = path
        self.run_id = run_id
        self._lock = threading.Lock()
        self.seq, self.prev = self._load_tail()

    def _load_tail(self):
        """Read seq/prev from the last record efficiently (tail seek)."""
        if not self.path.exists():
            return 0, "0" * 64
        try:
            with open(self.path, "rb") as f:
                f.seek(0, os.SEEK_END)
                size = f.tell()
                f.seek(max(0, size - 65536))
                chunk = f.read().decode("utf-8", errors="replace")
        except OSError:
            return 0, "0" * 64
        lines = [l for l in chunk.splitlines() if l.strip()]
        if not lines:
            return 0, "0" * 64
        try:
            rec = json.loads(lines[-1])
            return int(rec.get("seq", 0)), rec.get("hash", "0" * 64)
        except (ValueError, TypeError):
            return 0, "0" * 64

    @staticmethod
    def _digest(prev: str, body: dict) -> str:
        canon = json.dumps(body, sort_keys=True, default=str, separators=(",", ":"))
        return hashlib.sha256((prev + canon).encode()).hexdigest()

    def emit(self, event: str, **kw):
        # Serialize across threads AND processes (flock) and re-sync the chain
        # tail under the lock, so concurrent runs cannot fork the hash chain.
        with self._lock:
            lock_path = self.path.with_suffix(".lock")
            with open(lock_path, "a+b") as lf:
                fcntl.flock(lf.fileno(), fcntl.LOCK_EX)
                try:
                    self.seq, self.prev = self._load_tail()
                    body = {"ts": utcnow(), "run_id": self.run_id, "seq": self.seq + 1,
                            "prev": self.prev, "event": event, **kw}
                    h = self._digest(self.prev, body)
                    body["hash"] = h
                    with open(self.path, "a", encoding="utf-8") as f:
                        f.write(json.dumps(body, sort_keys=True, default=str) + "\n")
                    self.seq += 1
                    self.prev = h
                finally:
                    fcntl.flock(lf.fileno(), fcntl.LOCK_UN)

    @staticmethod
    def verify_chain(path: Path) -> dict:
        """Verify the hash chain end-to-end. Records predating the chain
        (no 'hash' field) are excluded and reported. Returns
        {ok, records, legacy, message}."""
        if not path.exists():
            return {"ok": True, "records": 0, "legacy": 0, "message": "no audit log yet"}
        prev = "0" * 64
        n = 0
        legacy = 0
        with open(path, "r", encoding="utf-8") as f:
            for lineno, line in enumerate(f, 1):
                line = line.strip()
                if not line:
                    continue
                try:
                    rec = json.loads(line)
                except ValueError:
                    return {"ok": False, "records": n, "legacy": legacy,
                            "message": f"line {lineno}: unparseable JSON"}
                h = rec.pop("hash", None)
                if h is None:
                    legacy += 1  # written before hash chaining existed
                    continue
                if rec.get("prev") != prev:
                    return {"ok": False, "records": n, "legacy": legacy,
                            "message": f"line {lineno}: chain link broken (prev mismatch)"}
                if h != Audit._digest(prev, rec):
                    return {"ok": False, "records": n, "legacy": legacy,
                            "message": f"line {lineno}: record hash mismatch (tampering)"}
                prev = h
                n += 1
        note = f"{n} chained records, chain intact"
        if legacy:
            note += f" ({legacy} legacy pre-chain records excluded)"
        return {"ok": True, "records": n, "legacy": legacy, "message": note}


def setup_logging(cfg: Config, verbose: int, quiet: bool, run_id: str):
    level = logging.DEBUG if verbose > 1 else logging.INFO if verbose else logging.WARNING
    console_level = logging.ERROR if quiet else (logging.INFO if verbose else logging.WARNING)
    fmt = logging.Formatter("%(asctime)s %(levelname)-7s %(message)s", "%Y-%m-%dT%H:%M:%S")

    LOG.setLevel(level)
    fh = logging.FileHandler(cfg.log_dir / f"run-{run_id}.log", encoding="utf-8")
    fh.setFormatter(fmt)
    fh.setLevel(logging.DEBUG)
    LOG.addHandler(fh)

    ch = logging.StreamHandler(sys.stderr)
    ch.setFormatter(fmt)
    ch.setLevel(console_level)
    LOG.addHandler(ch)


class StopController:
    """Graceful shutdown on SIGINT/SIGTERM; keeps state consistent and
    resumable. A third signal force-quits."""

    def __init__(self):
        self.event = threading.Event()
        self._count = 0

    def install(self):
        signal.signal(signal.SIGINT, self._handler)
        signal.signal(signal.SIGTERM, self._handler)

    def _handler(self, signum, frame):
        self._count += 1
        if self._count >= 3:
            os._exit(EXIT_INTERRUPT)
        LOG.warning("received %s — finishing in-flight work, then stopping "
                    "(repeat to force-quit)", signal.Signals(signum).name)
        self.event.set()


# ---------------------------------------------------------------------------
# Progress reporting + monitoring heartbeat
# ---------------------------------------------------------------------------

class Progress:
    def __init__(self, total: int, label: str, cfg: Config, run_id: str,
                 stop: StopController):
        self.total = total
        self.label = label
        self.interval = cfg.progress_interval
        self.heartbeat_path = cfg.state_dir / "heartbeat.json"
        self.run_id = run_id
        self.stop = stop
        self.done = 0
        self.ok = 0
        self.fail = 0
        self.bytes_in = 0
        self.bytes_out = 0
        self.t0 = time.monotonic()
        self._lock = threading.Lock()
        self._thread = None

    def advance(self, ok: bool, bytes_in: int = 0, bytes_out: int = 0):
        with self._lock:
            self.done += 1
            self.ok += ok
            self.fail += (not ok)
            self.bytes_in += bytes_in
            self.bytes_out += bytes_out

    def start(self):
        self._thread = threading.Thread(target=self._loop, daemon=True, name="progress")
        self._thread.start()

    def _loop(self):
        while not self.stop.event.wait(self.interval):
            self.render()
            self._heartbeat()

    def _snapshot(self):
        with self._lock:
            return self.done, self.ok, self.fail, self.bytes_in, self.bytes_out

    def _heartbeat(self):
        done, ok, fail, bi, bo = self._snapshot()
        elapsed = max(time.monotonic() - self.t0, 1e-6)
        rate = done / elapsed
        rec = {"ts": utcnow(), "run_id": self.run_id, "pid": os.getpid(),
               "label": self.label, "done": done, "total": self.total,
               "ok": ok, "fail": fail, "rate_ips": round(rate, 3),
               "eta_s": round((self.total - done) / rate, 1) if rate > 0 else None,
               "bytes_in": bi, "bytes_out": bo}
        tmp = self.heartbeat_path.with_suffix(".tmp")
        with contextlib.suppress(OSError):
            tmp.write_text(json.dumps(rec), encoding="utf-8")
            os.replace(tmp, self.heartbeat_path)

    def render(self):
        done, ok, fail, bi, bo = self._snapshot()
        elapsed = max(time.monotonic() - self.t0, 1e-6)
        rate = done / elapsed
        eta = (self.total - done) / rate if rate > 0 else 0
        pct = (100.0 * done / self.total) if self.total else 100.0
        saved = (100.0 * (1 - bo / bi)) if bi else 0.0
        sys.stderr.write(
            f"\r[{self.label}] {done:,}/{self.total:,} ({pct:5.1f}%)  {rate:5.2f}/s  "
            f"ETA {eta/60:6.1f}m  in={bi/2**30:6.2f}GiB out={bo/2**30:6.2f}GiB  "
            f"saved={saved:4.1f}%  fail={fail}   ")
        sys.stderr.flush()

    def finish(self):
        self.render()
        self._heartbeat()
        sys.stderr.write("\n")


# ---------------------------------------------------------------------------
# Process/IO helpers
# ---------------------------------------------------------------------------

def sha256_file(path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            b = f.read(CHUNK)
            if not b:
                break
            h.update(b)
    return h.hexdigest()


def run_checked(cmd: list, timeout: float, purpose: str):
    """Run a subprocess; classify failures as permanent vs transient."""
    try:
        p = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                           timeout=timeout)
    except subprocess.TimeoutExpired:
        raise TransientError(f"{purpose}: timed out after {timeout:.0f}s: {' '.join(map(str, cmd))}")
    except OSError as e:
        raise TransientError(f"{purpose}: cannot execute {cmd[0]}: {e}")
    if p.returncode != 0:
        err = (p.stderr or b"").decode(errors="replace").strip()[-500:]
        raise PermanentError(f"{purpose}: exit {p.returncode}: {err}")
    return p


def fsync_replace(tmp: Path, final: Path):
    """Durably publish an artifact: fsync file, atomic rename, fsync dir."""
    fd = os.open(tmp, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(tmp, final)
    dfd = os.open(final.parent, os.O_RDONLY)
    try:
        os.fsync(dfd)
    finally:
        os.close(dfd)


def free_bytes(path: Path) -> int:
    st = os.statvfs(path)
    return st.f_bavail * st.f_frsize


# ---------------------------------------------------------------------------
# Core per-file operations
# ---------------------------------------------------------------------------

def encode_one(cfg: Config, rec: dict, run_id: str, audit: Audit) -> dict:
    """Encode one source file to .jxl, atomically, with hash bookkeeping."""
    name = rec["name"]
    src = cfg.src / name
    out = cfg.dst / out_name(name)
    tmp = cfg.tmp_dir / f".enc-{os.getpid()}-{threading.get_ident()}-{uuid.uuid4().hex[:8]}.jxl"

    t0 = time.monotonic()
    try:
        st = src.stat()
        if rec["src_size"] is not None and (
                st.st_size != rec["src_size"] or st.st_mtime_ns != rec["src_mtime_ns"]):
            raise TransientError("source changed since scan; rescan required")

        # Cheap integrity gate: confirm it really is a JPEG bitstream.
        with open(src, "rb") as f:
            magic = f.read(3)
        if magic != b"\xff\xd8\xff":
            raise PermanentError(f"not a JPEG bitstream (magic={magic.hex()})")

        src_sha = sha256_file(src)
        cmd = [cfg.encoder, str(src), str(tmp), *cfg.effective_encoder_args()]
        run_checked(cmd, cfg.timeout_enc, "encode")

        jxl_size = tmp.stat().st_size
        if jxl_size == 0:
            raise TransientError("encoder produced empty output")
        jxl_sha = sha256_file(tmp)
        fsync_replace(tmp, out)
        # Preserve original timestamps on the artifact.
        os.utime(out, ns=(st.st_atime_ns, st.st_mtime_ns))

        enc_ms = int((time.monotonic() - t0) * 1000)
        audit.emit("encode_ok", name=name, src_bytes=st.st_size, jxl_bytes=jxl_size,
                   enc_ms=enc_ms, src_sha256=src_sha, jxl_sha256=jxl_sha)
        return {"jxl_size": jxl_size, "jxl_sha256": jxl_sha, "src_sha256": src_sha,
                "src_size": st.st_size, "enc_ms": enc_ms,
                "settings": cfg.settings_fingerprint()}
    finally:
        with contextlib.suppress(FileNotFoundError):
            tmp.unlink()


def verify_one(cfg: Config, rec: dict, run_id: str, audit: Audit) -> dict:
    """Round-trip verify: djxl must reconstruct the byte-identical original."""
    name = rec["name"]
    src = cfg.src / name
    out = cfg.dst / out_name(name)
    tmp = cfg.tmp_dir / f".ver-{os.getpid()}-{threading.get_ident()}-{uuid.uuid4().hex[:8]}.jpg"

    t0 = time.monotonic()
    try:
        if not out.exists():
            raise PermanentError("output .jxl missing")
        # 1. Artifact integrity: stored hash vs on-disk hash.
        jxl_sha = sha256_file(out)
        if rec.get("jxl_sha256") and jxl_sha != rec["jxl_sha256"]:
            raise PermanentError("jxl hash mismatch (bit-rot or tampering)")

        # 2. Byte-exact reconstruction of the original JPEG.
        cmd = [cfg.decoder, str(out), str(tmp), "--num_threads=1", "--quiet",
               *cfg.decoder_args]
        run_checked(cmd, cfg.timeout_dec, "decode")
        recon_sha = sha256_file(tmp)
        ref_sha = rec.get("src_sha256") or sha256_file(src)
        if recon_sha != ref_sha:
            raise PermanentError(
                f"reconstruction mismatch: jxl→jpeg {recon_sha[:16]}… != original {ref_sha[:16]}…")

        ver_ms = int((time.monotonic() - t0) * 1000)
        audit.emit("verify_ok", name=name, ver_ms=ver_ms, sha256=recon_sha,
                   decoder=cfg.decoder_version)
        return {"ver_ms": ver_ms, "sha256": recon_sha}
    finally:
        with contextlib.suppress(FileNotFoundError):
            tmp.unlink()


# ---------------------------------------------------------------------------
# Parallel runner with retries
# ---------------------------------------------------------------------------

def run_pool(cfg: Config, items: list, worker, label: str, stop: StopController,
             audit: Audit, run_id: str, db: Database, on_result=None):
    """Execute worker(cfg, rec, ...) over items with bounded parallelism and a
    per-item retry policy. Returns (ok_count, fail_count)."""
    progress = Progress(len(items), label, cfg, run_id, stop)
    progress.start()
    lock = threading.Lock()

    def task(rec):
        if stop.event.is_set():
            return None
        attempts = 0
        last_err = None
        permanent = False
        while attempts < cfg.retries and not stop.event.is_set():
            attempts += 1
            try:
                result = worker(cfg, rec, run_id, audit)
                jxl = result.get("jxl_size", 0) if isinstance(result, dict) else 0
                progress.advance(True, rec.get("src_size") or 0, jxl)
                return {"ok": True, "rec": rec, "result": result, "attempts": attempts}
            except PermanentError as e:
                last_err, permanent = e, True
                break
            except TransientError as e:
                last_err = e
                if attempts < cfg.retries:
                    backoff = min(2.0 ** (attempts - 1), 10.0)
                    LOG.warning("transient error on %s (attempt %d/%d): %s — retrying in %.1fs",
                                rec["name"], attempts, cfg.retries, e, backoff)
                    stop.event.wait(backoff)
            except Exception as e:  # noqa: BLE001 — last-resort guard
                last_err = e
                LOG.exception("unexpected error on %s", rec["name"])
                break
        progress.advance(False)
        return {"ok": False, "rec": rec, "error": last_err,
                "attempts": attempts, "permanent": permanent}

    with ThreadPoolExecutor(max_workers=cfg.workers,
                            thread_name_prefix=label) as pool:
        futures = [pool.submit(task, rec) for rec in items]
        for fut in futures:
            r = fut.result()
            if r is None:
                progress.advance(False)
                continue
            with lock:
                try:
                    if on_result is not None:
                        on_result(r)
                except Exception:
                    LOG.exception("result handler failed for %s", r["rec"]["name"])
                db.commit()
    progress.finish()
    return progress.ok, progress.fail


# ---------------------------------------------------------------------------
# Preflight / tool resolution
# ---------------------------------------------------------------------------

def resolve_tools(cfg: Config) -> str:
    """Locate encoder/decoder and capture both versions."""
    for tool in (cfg.encoder, cfg.decoder):
        if not Path(tool).is_file() and shutil.which(tool) is None:
            raise ConfigError(f"required tool not found: {tool}")
    for attr, tool in (("encoder_version", cfg.encoder), ("decoder_version", cfg.decoder)):
        p = subprocess.run([tool, "--version"], capture_output=True, text=True)
        out = (p.stdout or p.stderr).strip()
        setattr(cfg, attr, out.splitlines()[0] if out else "?")
    return cfg.encoder_version


def preflight(cfg: Config, need_src: bool, need_space: bool):
    """Environment sanity checks before doing real work."""
    if need_src and not cfg.src.is_dir():
        raise ConfigError(f"source directory not found: {cfg.src}")
    if need_space:
        for label, d in (("output", cfg.dst), ("state", cfg.state_dir)):
            free = free_bytes(d)
            if free < cfg.min_free_disk:
                raise ConfigError(
                    f"insufficient free space on {label} volume ({d}): "
                    f"{free / 2**30:.2f} GiB < required {cfg.min_free_disk / 2**30:.2f} GiB")
            if free < 2 * cfg.min_free_disk:
                LOG.warning("low free space on %s volume: %.2f GiB", label, free / 2**30)


# ---------------------------------------------------------------------------
# Subcommands
# ---------------------------------------------------------------------------

def cmd_scan(cfg: Config, args, run_id: str, audit: Audit, db: Database) -> int:
    t0 = time.monotonic()
    names = set()
    stems = {}
    n_new = 0
    with os.scandir(cfg.src) as it:
        for e in it:
            if not e.is_file(follow_symlinks=False):
                continue
            if os.path.splitext(e.name)[1].lower() not in cfg.extensions:
                continue
            try:
                e.name.encode("utf-8")  # names must round-trip through SQLite
            except UnicodeEncodeError:
                LOG.warning("skipping non-UTF-8 name: %r", e.name)
                continue
            try:
                st = e.stat(follow_symlinks=False)
            except OSError as ex:
                LOG.warning("stat failed for %s: %s", e.name, ex)
                continue
            names.add(e.name)
            status = db.record_scan(e.name, st.st_size, st.st_mtime_ns)
            n_new += status == ST_PENDING
            stems.setdefault(out_name(e.name), []).append(e.name)

    # Output-name collision guard (e.g. a.jpg + a.jpeg → both a.jxl).
    n_skipped = 0
    for jxl, members in stems.items():
        if len(members) > 1:
            for m in members:
                db.mark_skipped(m, f"output name collision: {jxl} claimed by {sorted(members)}")
                n_skipped += 1
            LOG.error("output-name collision for %s: %s", jxl, sorted(members))

    n_missing = db.mark_missing(names)
    db.commit()
    LOG.info("scan complete: %d image(s), %d new, %d missing, %d collision-skipped in %.1fs",
             len(names), n_new, n_missing, n_skipped, time.monotonic() - t0)
    print(f"scan: {len(names):,} images in {cfg.src} "
          f"({n_new:,} new, {n_missing:,} missing, {n_skipped:,} collision-skipped)")
    return EXIT_OK


def cmd_convert(cfg: Config, args, run_id: str, audit: Audit, db: Database,
                stop: StopController) -> int:
    if cfg.force:
        items = db.fetch_workset(ENCODABLE_STATES + (ST_ENCODED, ST_VERIFIED, ST_FAILED))
    else:
        items = db.fetch_workset(ENCODABLE_STATES)
        # Adopt new encoder settings: re-encode files encoded with a different
        # settings fingerprint. Files already encoded with current settings
        # wait for verification instead of being redone.
        fp = cfg.settings_fingerprint()
        items += [r for r in db.fetch_workset((ST_ENCODED,))
                  if r["enc_settings"] != fp]

    names = cfg.workset([r["name"] for r in items]) if cfg.sample else None
    if names is not None:
        allow = set(names)
        items = [r for r in items if r["name"] in allow]
    if cfg.limit:
        items = items[: cfg.limit]

    if not items:
        print("convert: nothing to do (all work complete or out of sample scope)")
        return EXIT_OK
    print(f"convert: {len(items):,} file(s), {cfg.workers} workers, "
          f"settings={cfg.settings_fingerprint()} ({cfg.encoder_version})")
    if cfg.dry_run:
        for r in items[:20]:
            print(f"  would encode: {r['name']}")
        if len(items) > 20:
            print(f"  … {len(items) - 20} more")
        return EXIT_OK

    verdicts = {"ver_ok": 0, "ver_fail": 0}

    def on_result(r):
        name = r["rec"]["name"]
        if r["ok"]:
            db.mark_encoded(name, r["result"]["jxl_size"], r["result"]["jxl_sha256"],
                            r["result"]["src_sha256"], r["result"]["enc_ms"],
                            r["result"]["settings"])
            if cfg.verify:
                try:
                    v = verify_one(cfg, db.get(name), run_id, audit)
                    db.mark_verified(name, v["ver_ms"], cfg.decoder_version)
                    audit.emit("file_verified", name=name)
                    verdicts["ver_ok"] += 1
                except (PermanentError, TransientError) as e:
                    db.mark_failed(name, f"post-encode verification: {e}", 1)
                    audit.emit("verify_fail", name=name, error=str(e))
                    verdicts["ver_fail"] += 1
        else:
            db.bump_attempt(name)
            if r.get("permanent") or r["attempts"] >= cfg.retries:
                db.mark_failed(name, r["error"], r["attempts"])
                audit.emit("encode_fail", name=name, error=str(r["error"]),
                           attempts=r["attempts"])
            else:
                db.mark_stale(name, r["error"])  # picked up on the next run

    ok, fail = run_pool(cfg, items, encode_one, "encode", stop, audit, run_id, db, on_result)
    if cfg.verify:
        print(f"convert: done — {ok:,} encoded, {fail:,} encode failures, "
              f"{verdicts['ver_ok']:,} verified, {verdicts['ver_fail']:,} verification failures")
    else:
        print(f"convert: done — {ok:,} encoded, {fail:,} failed (verification skipped)")
    return EXIT_FAILURES if fail or verdicts["ver_fail"] else EXIT_OK


def cmd_verify(cfg: Config, args, run_id: str, audit: Audit, db: Database,
               stop: StopController) -> int:
    items = db.fetch_workset((ST_ENCODED, ST_VERIFIED) if cfg.force else (ST_ENCODED,))
    names = cfg.workset([r["name"] for r in items]) if cfg.sample else None
    if names is not None:
        allow = set(names)
        items = [r for r in items if r["name"] in allow]
    if cfg.limit:
        items = items[: cfg.limit]
    if not items:
        print("verify: nothing to verify")
        return EXIT_OK
    print(f"verify: {len(items):,} file(s), {cfg.workers} workers, decoder={cfg.decoder_version}")

    def on_result(r):
        name = r["rec"]["name"]
        if r["ok"]:
            db.mark_verified(name, r["result"]["ver_ms"], cfg.decoder_version)
            audit.emit("file_verified", name=name)
        else:
            db.bump_attempt(name)
            if "hash mismatch" in str(r["error"]) or "missing" in str(r["error"]):
                db.mark_stale(name, r["error"])  # auto-repair via re-encode
                audit.emit("verify_repair_queued", name=name, error=str(r["error"]))
            else:
                db.mark_failed(name, r["error"], r["attempts"])
                audit.emit("verify_fail", name=name, error=str(r["error"]))

    ok, fail = run_pool(cfg, items, verify_one, "verify", stop, audit, run_id, db, on_result)
    print(f"verify: done — {ok:,} verified, {fail:,} failed")
    return EXIT_FAILURES if fail else EXIT_OK


def cmd_status(cfg: Config, args, run_id, audit, db: Database, stop) -> int:
    c = db.counts()
    total = sum(v["count"] for v in c.values())
    s = db.stats()
    fails = db.failures()
    lock = PipelineLock.inspect(cfg.lock_path)
    out = {
        "source": str(cfg.src), "output": str(cfg.dst), "files_total": total,
        "by_status": c,
        "converted": s["converted"],
        "compression_ratio": (s["jxl_bytes"] / s["src_bytes"]) if s["src_bytes"] else 0,
        "encode_ms": {"mean": s["mean_enc_ms"], "p50": s["p50_enc_ms"],
                      "p95": s["p95_enc_ms"], "p99": s["p99_enc_ms"]},
        "lock": lock,
        "failures": fails[:10],
        "failures_total": len(fails),
    }
    if getattr(args, "json", False):
        print(json.dumps(out, indent=2))
        return EXIT_OK
    print(f"source : {cfg.src}")
    print(f"output : {cfg.dst}")
    print(f"files  : {total:,}")
    for st in ALL_STATES:
        if st in c:
            v = c[st]
            print(f"  {st:<9} {v['count']:>7,}  src={v['src_bytes']/2**30:8.3f}GiB  "
                  f"jxl={v['jxl_bytes']/2**30:8.3f}GiB")
    if s["converted"]:
        ratio = out["compression_ratio"]
        print(f"converted: {s['converted']:,}  ratio={ratio:.4f}  "
              f"saved={(1-ratio)*100:.2f}%  enc p50={s['p50_enc_ms']}ms p95={s['p95_enc_ms']}ms")
    if lock["held"]:
        state = " (this process)" if lock["self"] else (" [STALE]" if lock["stale"] else "")
        print(f"lock   : HELD by {lock['holder']}{state}")
    else:
        print("lock   : free")
    if fails:
        print(f"failures: {len(fails)}")
        for f in fails[:10]:
            print(f"  {f['name']}: {f['error']}")
    return EXIT_OK


def cmd_report(cfg: Config, args, run_id, audit, db: Database, stop,
               json_path=None, csv_path=None) -> int:
    json_path = json_path or getattr(args, "json", None)
    csv_path = csv_path or getattr(args, "csv", None)
    c = db.counts()
    s = db.stats()
    fails = db.failures()
    total_n = sum(v["count"] for v in c.values())
    ratio = (s["jxl_bytes"] / s["src_bytes"]) if s["src_bytes"] else 0.0
    summary = {
        "generated_at": utcnow(),
        "pipeline_version": __version__,
        "source": str(cfg.src), "output": str(cfg.dst),
        "encoder": cfg.encoder, "encoder_version": cfg.encoder_version,
        "decoder": cfg.decoder, "decoder_version": cfg.decoder_version,
        "settings_fingerprint": cfg.settings_fingerprint(),
        "files_total": total_n,
        "by_status": c,
        "converted": s["converted"],
        "src_bytes_converted": s["src_bytes"],
        "jxl_bytes_converted": s["jxl_bytes"],
        "compression_ratio": ratio,
        "space_saved_pct": (1 - ratio) * 100,
        "encode_ms": {"mean": s["mean_enc_ms"], "p50": s["p50_enc_ms"],
                      "p95": s["p95_enc_ms"], "p99": s["p99_enc_ms"]},
        "verify_ms_mean": s["mean_ver_ms"],
        "failures": fails,
    }
    print(json.dumps(summary, indent=2))
    if json_path:
        Path(json_path).parent.mkdir(parents=True, exist_ok=True)
        Path(json_path).write_text(json.dumps(summary, indent=2), encoding="utf-8")
        print(f"wrote {json_path}", file=sys.stderr)
    if csv_path:
        with open(csv_path, "w", newline="", encoding="utf-8") as fh:
            w = csv.writer(fh)
            w.writerow(["name", "status", "src_size", "jxl_size", "src_sha256",
                        "jxl_sha256", "enc_ms", "ver_ms", "ver_decoder", "attempts",
                        "error", "encoded_at", "verified_at", "updated_at"])
            for r in db.fetch_workset(ALL_STATES):
                w.writerow([r["name"], r["status"], r["src_size"], r["jxl_size"],
                            r["src_sha256"], r["jxl_sha256"], r["enc_ms"], r["ver_ms"],
                            r.get("ver_decoder"), r["attempts"], r["error"],
                            r["encoded_at"], r["verified_at"], r["updated_at"]])
        print(f"wrote {csv_path}", file=sys.stderr)
    return EXIT_FAILURES if fails else EXIT_OK


def parse_grid(spec: str) -> list:
    """Grid syntax: '@label arg arg…; @label2 arg…' (raw encoder args per
    config). Thread count is forced to 1 and --quiet added unless specified."""
    configs = []
    for chunk in spec.split(";"):
        chunk = chunk.strip()
        if not chunk:
            continue
        parts = chunk.split()
        if parts[0].startswith("@"):
            label = re.sub(r"[^A-Za-z0-9_.-]", "_", parts[0][1:])
            args = parts[1:]
        else:
            label = f"cfg{len(configs)}"
            args = parts
        if not any(a.startswith("--num_threads") for a in args):
            args = [*args, "--num_threads=1"]
        if "--quiet" not in args:
            args = [*args, "--quiet"]
        configs.append((label, args))
    return configs


def cmd_tune(cfg: Config, args, run_id: str, audit: Audit, db: Database, stop) -> int:
    """Benchmark an encoder-settings grid on a deterministic sample. Every
    candidate output is round-trip verified: a config that is not bit-exact is
    disqualified regardless of size."""
    grid = parse_grid(args.grid)
    if not grid:
        raise ConfigError("empty tuning grid")
    all_names = db.all_names()
    if not all_names:
        raise ConfigError("no files in state DB; run 'scan' first")
    sample = cfg.workset(all_names)
    total_files = db.total_files()
    print(f"tune: {len(sample)} sample file(s) of {total_files:,}, {len(grid)} config(s), "
          f"{cfg.workers} workers, encoder={cfg.encoder_version}")

    results = []
    for label, extra_args in grid:
        outdir = cfg.state_dir / "tune" / label
        shutil.rmtree(outdir, ignore_errors=True)
        outdir.mkdir(parents=True, exist_ok=True)
        total_in = total_out = 0
        failures = 0
        enc_times = []

        def worker(cfg, rec, run_id, audit, extra=extra_args, outdir=outdir):
            src = cfg.src / rec["name"]
            tmp = outdir / (os.path.splitext(rec["name"])[0] + ".jxl")
            rtmp = outdir / (os.path.splitext(rec["name"])[0] + ".roundtrip.jpg")
            try:
                t0 = time.monotonic()
                run_checked([cfg.encoder, str(src), str(tmp), *extra],
                            cfg.timeout_enc, "tune-encode")
                el = time.monotonic() - t0
                size = tmp.stat().st_size
                # Correctness gate: reconstruction must be byte-exact.
                run_checked([cfg.decoder, str(tmp), str(rtmp), "--num_threads=1", "--quiet"],
                            cfg.timeout_dec, "tune-decode")
                if sha256_file(rtmp) != sha256_file(src):
                    raise PermanentError("tune: reconstruction mismatch")
                return {"jxl_size": size, "_wall": el}
            finally:
                with contextlib.suppress(FileNotFoundError):
                    tmp.unlink()
                with contextlib.suppress(FileNotFoundError):
                    rtmp.unlink()

        items = [db.get(n) for n in sample]
        t0 = time.monotonic()
        with ThreadPoolExecutor(max_workers=cfg.workers) as pool:
            futs = {pool.submit(worker, cfg, r, run_id, audit): r for r in items}
            for f, r in futs.items():
                try:
                    res = f.result()
                    total_in += r["src_size"] or 0
                    total_out += res["jxl_size"]
                    enc_times.append(res["_wall"])
                except Exception as e:  # noqa: BLE001
                    failures += 1
                    LOG.error("tune: %s failed: %s", r["name"], e)
        elapsed = max(time.monotonic() - t0, 1e-6)
        if not args.keep_tune:
            shutil.rmtree(outdir, ignore_errors=True)
        n_ok = len(items) - failures
        ratio = total_out / total_in if total_in else 0
        entry = {
            "label": label, "args": extra_args, "files": n_ok, "failures": failures,
            "src_bytes": total_in, "jxl_bytes": total_out, "ratio": ratio,
            "wall_s": elapsed, "throughput_ips": n_ok / elapsed,
            "mean_enc_ms": int(1000 * sum(enc_times) / len(enc_times)) if enc_times else 0,
            "projected_corpus_jxl_bytes": int(total_out / n_ok * total_files) if n_ok else 0,
        }
        results.append(entry)
        print(f"  {label:<20} bytes={total_out:,} ratio={ratio:.5f} "
              f"wall={elapsed:6.1f}s ({entry['throughput_ips']:.2f} img/s, "
              f"{entry['mean_enc_ms']}ms/img) fail={failures}")

    results.sort(key=lambda r: (r["failures"], r["jxl_bytes"], r["wall_s"]))
    out_path = cfg.state_dir / "tune" / f"results-{run_id}.json"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(results, indent=2), encoding="utf-8")
    best = results[0]
    print("\nranking (best first, bit-exact verified):")
    for r in results:
        marker = "  <== best" if r is best else ""
        print(f"  {r['label']:<20} {r['jxl_bytes']:>12,} bytes  "
              f"{r['wall_s']:7.1f}s  fail={r['failures']}{marker}")
    print(f"\nbest: {best['label']}  args: {' '.join(best['args'])}")
    print(f"projected corpus output: {best['projected_corpus_jxl_bytes']:,} bytes")
    print(f"results written to {out_path}")
    return EXIT_OK


# ---------------------------------------------------------------------------
# doctor / backup / gc
# ---------------------------------------------------------------------------

def cmd_doctor(cfg: Config, args, run_id, audit, db: Database, stop) -> int:
    """fsck-style consistency checks; --fix repairs what can be repaired."""
    findings = []  # (level, check, message)

    def add(level, check, message):
        findings.append({"level": level, "check": check, "message": message})

    # 1. DB integrity
    problems = db.integrity_check()
    if problems == ["ok"]:
        add("ok", "db_integrity", "SQLite integrity_check passed")
    else:
        add("err", "db_integrity", "; ".join(problems[:5]))

    # 2. Disk space
    for label, d in (("output", cfg.dst), ("state", cfg.state_dir)):
        free = free_bytes(d)
        level = "err" if free < cfg.min_free_disk else "warn" if free < 2 * cfg.min_free_disk else "ok"
        add(level, "disk_space", f"{label} volume: {free / 2**30:.2f} GiB free")

    # 3. Lock
    lock = PipelineLock.inspect(cfg.lock_path)
    if not lock["held"]:
        add("ok", "lock", "no active pipeline lock")
    elif lock["self"]:
        add("ok", "lock", "held by this run (exclusive access)")
    elif lock["stale"]:
        add("warn", "lock", f"stale lock from dead process: {lock['holder']}")
    else:
        add("ok", "lock", f"held by live process: {lock['holder']}")

    # 4. Audit chain
    chain = Audit.verify_chain(cfg.log_dir / "audit.jsonl")
    add("ok" if chain["ok"] else "err", "audit_chain", chain["message"])

    # 5. Artifact consistency
    rows = db.fetch_workset((ST_ENCODED, ST_VERIFIED))
    orphans = set()
    known = {out_name(r["name"]) for r in db.fetch_workset(ALL_STATES)}
    if cfg.dst.is_dir():
        with os.scandir(cfg.dst) as it:
            for e in it:
                if e.is_file() and e.name.endswith(".jxl") and e.name not in known:
                    orphans.add(e.name)
    if orphans:
        add("warn", "orphan_artifacts",
            f"{len(orphans)} .jxl file(s) with no DB record "
            f"(e.g. {sorted(orphans)[:3]})")
    else:
        add("ok", "orphan_artifacts", "no orphan .jxl artifacts")

    n_missing = n_drift = 0
    for r in rows:
        a = cfg.dst / out_name(r["name"])
        if not a.exists():
            n_missing += 1
            if args.fix:
                db.mark_stale(r["name"], "doctor: artifact missing")
        elif r["jxl_size"] is not None and a.stat().st_size != r["jxl_size"]:
            n_drift += 1
            if args.fix:
                db.mark_stale(r["name"], "doctor: artifact size drift")
    add("err" if n_missing else "ok", "artifact_missing",
        f"{n_missing} DB-tracked artifact(s) missing" + (" (repaired)" if args.fix and n_missing else ""))
    add("warn" if n_drift else "ok", "artifact_size_drift",
        f"{n_drift} artifact(s) with size drift" + (" (repaired)" if args.fix and n_drift else ""))

    # 6. Deep hash drift (optional)
    if args.deep:
        n_hash = 0
        for r in rows:
            a = cfg.dst / out_name(r["name"])
            if a.exists() and r["jxl_sha256"] and sha256_file(a) != r["jxl_sha256"]:
                n_hash += 1
                if args.fix:
                    db.mark_stale(r["name"], "doctor: artifact hash drift (bit-rot)")
        add("warn" if n_hash else "ok", "artifact_hash_drift",
            f"{n_hash} artifact(s) with hash drift" + (" (repaired)" if args.fix and n_hash else ""))

    # 7. Housekeeping
    tmp_files = list(cfg.tmp_dir.glob("*")) if cfg.tmp_dir.is_dir() else []
    add("ok" if not tmp_files else "warn", "tmp_cleanliness",
        f"{len(tmp_files)} leftover tmp file(s), "
        f"{sum(f.stat().st_size for f in tmp_files if f.is_file()) / 2**20:.1f} MiB"
        if tmp_files else "no tmp leftovers")

    fails = db.failures()
    add("warn" if fails else "ok", "failed_files",
        f"{len(fails)} file(s) in failed state" + (f"; e.g. {fails[0]['name']}: {fails[0]['error'][:80]}" if fails else ""))

    db.commit()

    # Output
    worst = {"ok": 0, "warn": 1, "err": 2}
    severity = max((worst[f["level"]] for f in findings), default=0)
    if getattr(args, "json", False):
        print(json.dumps({"generated_at": utcnow(), "severity": severity,
                          "findings": findings}, indent=2))
    else:
        for f in findings:
            print(f"  [{f['level']:>3}] {f['check']:<20} {f['message']}")
        print(f"doctor: {'HEALTHY' if severity == 0 else 'WARNINGS' if severity == 1 else 'ERRORS'}")
    return EXIT_OK if severity == 0 else EXIT_FAILURES if severity == 1 else EXIT_CONFIG


def cmd_backup(cfg: Config, args, run_id, audit, db: Database, stop) -> int:
    cfg.backup_dir.mkdir(parents=True, exist_ok=True)
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    dest = cfg.backup_dir / f"pipeline-{ts}.db"
    if cfg.dry_run:
        print(f"backup: would write {dest}")
        return EXIT_OK
    db.commit()
    conn = db._conn()
    conn.execute("VACUUM INTO ?", (str(dest),))
    # Integrity-check the backup before declaring success.
    chk = sqlite3.connect(dest)
    problems = [r[0] for r in chk.execute("PRAGMA integrity_check").fetchall()]
    chk.close()
    if problems != ["ok"]:
        dest.unlink(missing_ok=True)
        raise ConfigError(f"backup failed integrity_check: {problems[:5]}")
    backups = sorted(cfg.backup_dir.glob("pipeline-*.db"))
    removed = []
    for old in backups[: max(0, len(backups) - args.keep)]:
        old.unlink(missing_ok=True)
        removed.append(old.name)
    audit.emit("backup_created", file=str(dest), bytes=dest.stat().st_size,
               pruned=removed)
    print(f"backup: wrote {dest} ({dest.stat().st_size / 2**20:.1f} MiB, integrity ok)"
          + (f"; pruned {len(removed)} old backup(s)" if removed else ""))
    return EXIT_OK


def cmd_gc(cfg: Config, args, run_id, audit, db: Database, stop) -> int:
    actions = []
    # 1. tmp leftovers (any age — they are garbage by definition once a run
    #    has exited; in-flight runs hold the lock and gc refuses to run then).
    for f in cfg.tmp_dir.glob("*"):
        if f.is_file():
            actions.append(("tmp", f))
    # 2. old run logs (keep newest N)
    logs = sorted(cfg.log_dir.glob("run-*.log"), key=lambda p: p.stat().st_mtime)
    for f in logs[: max(0, len(logs) - args.keep_logs)]:
        actions.append(("log", f))
    # 3. old backups (keep newest N)
    backups = sorted(cfg.backup_dir.glob("pipeline-*.db"), key=lambda p: p.stat().st_mtime)
    for f in backups[: max(0, len(backups) - args.keep_backups)]:
        actions.append(("backup", f))
    # 4. tune artifacts
    if (cfg.state_dir / "tune").is_dir():
        for d in (cfg.state_dir / "tune").iterdir():
            if d.is_dir():
                actions.append(("tune-dir", d))
    total = 0
    for kind, f in actions:
        sz = f.stat().st_size if f.is_file() else sum(
            x.stat().st_size for x in f.rglob("*") if x.is_file())
        total += sz
        if cfg.dry_run:
            print(f"  would remove [{kind}] {f} ({sz / 2**20:.1f} MiB)")
        else:
            (f.unlink if f.is_file() else shutil.rmtree)(f)
    verb = "would free" if cfg.dry_run else "freed"
    print(f"gc: {len(actions)} item(s), {verb} {total / 2**20:.1f} MiB")
    if not cfg.dry_run:
        audit.emit("gc", items=len(actions), bytes=total)
    return EXIT_OK


# ---------------------------------------------------------------------------
# selftest — hermetic end-to-end acceptance suite
# ---------------------------------------------------------------------------

def cmd_selftest(cfg: Config, args, run_id, audit, db: Database, stop) -> int:
    """End-to-end acceptance test on a synthetic corpus from fixtures/.
    Exercises: scan, convert+inline verify, failure taxonomy, bit-rot
    detection and repair, stale-source re-encode, locking, audit chain,
    state machine, doctor. Leaves no state behind unless --keep."""
    fixtures = Path(__file__).resolve().parent / "fixtures"
    required = ["fixture_420.jpg", "fixture_444.jpg", "fixture_progressive.jpg",
                "fixture_gray.jpg", "corrupt.jpg", "notimage.jpg"]
    missing = [f for f in required if not (fixtures / f).is_file()]
    if missing:
        print(f"selftest: FAIL — missing fixtures: {missing}")
        return EXIT_CONFIG

    sb = cfg.state_dir / "selftest" / run_id
    src, dst, state = sb / "src", sb / "dst", sb / "state"
    for d in (src, dst, state):
        d.mkdir(parents=True, exist_ok=True)
    for f in required:
        shutil.copy(fixtures / f, src / f)

    results = []

    def check(name, cond, detail=""):
        results.append((name, bool(cond), detail))
        print(f"  [{'PASS' if cond else 'FAIL'}] {name}" + (f" — {detail}" if detail else ""))

    def run(*cmd_args):
        cmd, rest = cmd_args[0], cmd_args[1:]
        p = subprocess.run(
            [sys.executable, str(Path(__file__).resolve()), cmd,
             "--src", str(src), "--dst", str(dst), "--state-dir", str(state),
             "--encoder", cfg.encoder, "--decoder", cfg.decoder,
             "--quiet", *rest],
            capture_output=True, text=True, timeout=1200)
        return p

    def counts():
        try:
            c = sqlite3.connect(state / "pipeline.db")
            out = {r[0]: r[1] for r in
                   c.execute("SELECT status, COUNT(*) FROM files GROUP BY status")}
            c.close()
            return out
        except sqlite3.OperationalError:
            return {}

    print(f"selftest: sandbox {sb}")
    try:
        # 1. scan
        p = run("scan")
        check("scan exits 0", p.returncode == 0, p.stdout.strip() or p.stderr[-200:])
        c = counts()
        check("scan enumerates 6 fixtures", sum(c.values()) == 6, str(c))

        # 2. convert + inline verify
        p = run("convert")
        c = counts()
        check("convert exits 1 (expected: 2 deliberate failures)", p.returncode == 1)
        check("4 fixtures verified byte-exact", c.get("verified") == 4, str(c))
        check("corrupt + non-image failed", c.get("failed") == 2, str(c))

        # 3. bit-rot detection and repair
        victim = dst / "fixture_420.jxl"
        data = bytearray(victim.read_bytes())
        data[len(data) // 2] ^= 0xFF
        victim.write_bytes(bytes(data))
        p = run("verify", "--force")
        c = counts()
        check("bit-rot detected → file marked stale",
              c.get("stale") == 1, f"verify rc={p.returncode} {c}")
        p = run("convert")
        c = counts()
        check("bit-rot repaired by re-encode", c.get("verified") == 4, str(c))
        p = run("verify", "--force")
        check("repaired artifact re-verifies clean", p.returncode == 0, p.stdout.strip())

        # 4. stale source detection (mtime change) + re-encode
        os.utime(src / "fixture_444.jpg", (time.time() + 5, time.time() + 5))
        p = run("scan")
        c = counts()
        check("modified source detected → stale", c.get("stale") == 1, str(c))
        p = run("convert")
        c = counts()
        check("stale source re-encoded + verified", c.get("verified") == 4, str(c))

        # 5. state machine guard
        try:
            c = sqlite3.connect(state / "pipeline.db")
            row = c.execute("SELECT name FROM files WHERE status='verified' LIMIT 1").fetchone()
            c.close()
            ddb = Database(state / "pipeline.db")
            try:
                ddb.mark_skipped(row[0], "selftest illegal transition")
                check("state machine rejects verified→skipped", False)
            except StateError:
                check("state machine rejects verified→skipped", True)
        except Exception as e:  # noqa: BLE001
            check("state machine guard", False, str(e))

        # 6. lock exclusivity
        try:
            with PipelineLock(state / "pipeline.lock"):
                try:
                    with PipelineLock(state / "pipeline.lock"):
                        check("lock is exclusive", False)
                except Exception:
                    check("lock is exclusive", True)
        except Exception as e:  # noqa: BLE001
            check("lock is exclusive", False, str(e))

        # 7. audit chain
        chain = Audit.verify_chain(state / "logs" / "audit.jsonl")
        check("audit hash chain intact", chain["ok"], chain["message"])

        # 8. doctor on sandbox
        p = run("doctor", "--json")
        sev = json.loads(p.stdout)["severity"] if p.returncode in (0, 1) else 2
        check("doctor reports no errors on healthy sandbox", sev <= 1,
              f"severity={sev}")

        # 9. report exports
        rep = sb / "report.json"
        p = run("report", "--json", str(rep))
        check("report JSON written", rep.is_file() and p.returncode == 1,
              f"rc={p.returncode} (1 expected: deliberate failures present)")
    finally:
        if not getattr(args, "keep", False):
            shutil.rmtree(sb, ignore_errors=True)

    n_fail = sum(1 for _, ok, _ in results if not ok)
    print(f"\nselftest: {len(results) - n_fail}/{len(results)} checks passed"
          + ("" if not args.keep else f"; sandbox kept at {sb}"))
    return EXIT_OK if n_fail == 0 else EXIT_FAILURES


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(
        prog=APP_NAME,
        description=f"{APP_NAME} v{__version__} — enterprise lossless JPEG → JPEG XL pipeline.",
        formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--version", action="version",
                    version=f"{APP_NAME} {__version__}")
    common = argparse.ArgumentParser(add_help=False)
    g = common.add_argument_group("pipeline")
    g.add_argument("--config", help="TOML config file (CLI flags override)")
    g.add_argument("--src", default="phone-import/Camera", help="source directory of JPEGs")
    g.add_argument("--dst", default="phone-import/Camera-jxl", help="output directory for .jxl")
    g.add_argument("--state-dir", default=None,
                   help="state directory (DB, logs, lock, backups, temp). "
                        "Default: $JXL_PIPELINE_STATE_DIR, else "
                        "$XDG_STATE_HOME/jxl-pipeline "
                        "(~/.local/state/jxl-pipeline), else a pre-existing "
                        "legacy ./jxl-pipeline/state")
    g.add_argument("--encoder", default="cjxl", help="encoder binary (or path)")
    g.add_argument("--decoder", default="djxl", help="decoder binary (or path)")
    g.add_argument("--encoder-arg", action="append", default=[],
                   help="extra raw encoder arg (repeatable)")
    g.add_argument("--decoder-arg", action="append", default=[],
                   help="extra raw decoder arg (repeatable)")
    g.add_argument("--effort", type=int, default=7, help="encoder effort 1..10 (default 7)")
    g.add_argument("--workers", type=int, default=0, help="parallel workers (default: nproc)")
    g.add_argument("--retries", type=int, default=3, help="attempts per file (default 3)")
    g.add_argument("--timeout", type=float, default=600.0, help="per-file timeout seconds")
    g.add_argument("--extensions", default="jpg,jpeg",
                   help="comma-separated image extensions to process")
    g.add_argument("--sample", type=int, default=0,
                   help="operate on a deterministic random sample of N files")
    g.add_argument("--seed", type=int, default=20261202, help="sampling seed")
    g.add_argument("--limit", type=int, default=0,
                   help="process at most N files this run (scheduler-friendly)")
    g.add_argument("--min-free-disk", type=int, default=1 << 30,
                   help="preflight minimum free bytes (default 1 GiB)")
    g.add_argument("--no-verify", action="store_true", help="skip round-trip verification")
    g.add_argument("--force", action="store_true", help="re-do completed work")
    g.add_argument("--dry-run", action="store_true", help="show work, change nothing")
    g.add_argument("--verbose", "-v", action="count", default=0)
    g.add_argument("--quiet", "-q", action="store_true")
    g.add_argument("--progress-interval", type=float, default=5.0)

    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("scan", parents=[common], help="enumerate sources into the state DB")
    p_tune = sub.add_parser("tune", parents=[common], help="benchmark encoder settings")
    p_tune.add_argument("--grid", required=True,
                        help="e.g. \"@e7 -e 7 -d 0 --lossless_jpeg=1; @e9 -e 9 -d 0 --lossless_jpeg=1\"")
    p_tune.add_argument("--keep-tune", action="store_true",
                        help="keep per-config artifacts for inspection")
    sub.add_parser("convert", parents=[common], help="encode pending/stale work")
    sub.add_parser("verify", parents=[common], help="round-trip verify outputs")
    sub.add_parser("run", parents=[common], help="scan + convert + verify + report")
    p_stat = sub.add_parser("status", parents=[common], help="print status")
    p_stat.add_argument("--json", action="store_true", help="machine-readable output")
    p_rep = sub.add_parser("report", parents=[common], help="print/export full report")
    p_rep.add_argument("--json", help="write summary JSON to this path")
    p_rep.add_argument("--csv", help="write per-file manifest CSV to this path")
    p_doc = sub.add_parser("doctor", parents=[common], help="consistency checks (fsck)")
    p_doc.add_argument("--fix", action="store_true", help="repair what can be repaired")
    p_doc.add_argument("--deep", action="store_true", help="also verify artifact hashes")
    p_doc.add_argument("--json", action="store_true", help="machine-readable output")
    p_bak = sub.add_parser("backup", parents=[common], help="integrity-checked DB backup")
    p_bak.add_argument("--keep", type=int, default=5, help="backups to retain (default 5)")
    p_gc = sub.add_parser("gc", parents=[common], help="retention cleanup")
    p_gc.add_argument("--keep-logs", type=int, default=30, help="run logs to retain")
    p_gc.add_argument("--keep-backups", type=int, default=5, help="backups to retain")
    p_st = sub.add_parser("selftest", parents=[common], help="end-to-end acceptance suite")
    p_st.add_argument("--keep", action="store_true", help="keep the test sandbox")
    return ap


def main(argv=None) -> int:
    argv = sys.argv[1:] if argv is None else argv

    # TOML config pre-pass: apply file values as parser defaults (CLI wins).
    pre = argparse.ArgumentParser(add_help=False)
    pre.add_argument("--config")
    pre_args, _ = pre.parse_known_args(argv)
    if pre_args.config:
        file_vals = load_config_file(pre_args.config)
    else:
        file_vals = {}

    parser = build_parser()
    if file_vals:
        parser.set_defaults(**file_vals)
    args = parser.parse_args(argv)

    try:
        cfg = Config.from_args(args)
    except ConfigError as e:
        print(f"error: {e}", file=sys.stderr)
        return EXIT_CONFIG

    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:6]
    setup_logging(cfg, args.verbose, args.quiet, run_id)
    audit = Audit(cfg.log_dir / "audit.jsonl", run_id)
    stop = StopController()
    stop.install()

    # Read-only commands skip the exclusive writer lock so monitoring and
    # backups remain possible during long runs (SQLite WAL keeps concurrent
    # reads consistent). Mutating commands keep the singleton lock.
    read_only = (args.cmd in ("status", "report", "backup")
                 or (args.cmd == "doctor" and not getattr(args, "fix", False)))
    lock_ctx = contextlib.nullcontext() if read_only else PipelineLock(cfg.lock_path)
    try:
        with lock_ctx:
            try:
                encoder_version = resolve_tools(cfg)
            except ConfigError as e:
                print(f"error: {e}", file=sys.stderr)
                return EXIT_CONFIG

            db = Database(cfg.db_path)
            needs_io = args.cmd in ("scan", "convert", "run", "tune", "selftest")
            preflight(cfg, need_src=needs_io, need_space=needs_io)

            settings = {"encoder_args": cfg.effective_encoder_args(),
                        "workers": cfg.workers,
                        "encoder_version": cfg.encoder_version,
                        "decoder": cfg.decoder,
                        "decoder_version": cfg.decoder_version,
                        "pipeline_version": __version__,
                        "sample": cfg.sample, "seed": cfg.seed, "limit": cfg.limit}
            db.run_start(run_id, args.cmd, settings, encoder_version)
            db.commit()
            audit.emit("run_start", mode=args.cmd, settings=settings)
            LOG.info("run %s: cmd=%s encoder=%s decoder=%s settings=%s",
                     run_id, args.cmd, cfg.encoder_version, cfg.decoder_version,
                     cfg.settings_fingerprint())

            exit_status = EXIT_OK
            try:
                if args.cmd == "scan":
                    exit_status = cmd_scan(cfg, args, run_id, audit, db)
                elif args.cmd == "tune":
                    exit_status = cmd_tune(cfg, args, run_id, audit, db, stop)
                elif args.cmd == "convert":
                    exit_status = cmd_convert(cfg, args, run_id, audit, db, stop)
                elif args.cmd == "verify":
                    exit_status = cmd_verify(cfg, args, run_id, audit, db, stop)
                elif args.cmd == "status":
                    exit_status = cmd_status(cfg, args, run_id, audit, db, stop)
                elif args.cmd == "report":
                    exit_status = cmd_report(cfg, args, run_id, audit, db, stop)
                elif args.cmd == "doctor":
                    exit_status = cmd_doctor(cfg, args, run_id, audit, db, stop)
                elif args.cmd == "backup":
                    exit_status = cmd_backup(cfg, args, run_id, audit, db, stop)
                elif args.cmd == "gc":
                    exit_status = cmd_gc(cfg, args, run_id, audit, db, stop)
                elif args.cmd == "selftest":
                    exit_status = cmd_selftest(cfg, args, run_id, audit, db, stop)
                elif args.cmd == "run":
                    s = cmd_scan(cfg, args, run_id, audit, db)
                    if stop.event.is_set():
                        exit_status = EXIT_INTERRUPT
                    else:
                        c = cmd_convert(cfg, args, run_id, audit, db, stop)
                        v = (cmd_verify(cfg, args, run_id, audit, db, stop)
                             if cfg.verify else EXIT_OK)
                        cmd_status(cfg, args, run_id, audit, db, stop)
                        cfg.report_dir.mkdir(parents=True, exist_ok=True)
                        cmd_report(cfg, args, run_id, audit, db, stop,
                                   json_path=str(cfg.report_dir / f"report-{run_id}.json"))
                        exit_status = max(c, v, s)
            except (ConfigError, StateError) as e:
                LOG.error("%s", e)
                exit_status = EXIT_CONFIG

            if stop.event.is_set() and exit_status != EXIT_CONFIG:
                exit_status = EXIT_INTERRUPT

            db.run_finish(run_id, exit_status, {"counts": db.counts()})
            db.commit()
            audit.emit("run_end", exit_status=exit_status, counts=db.counts())
            LOG.info("run %s finished with exit=%d", run_id, exit_status)
            return exit_status
    except ConfigError as e:
        print(f"error: {e}", file=sys.stderr)
        return EXIT_CONFIG
    except KeyboardInterrupt:
        return EXIT_INTERRUPT


if __name__ == "__main__":
    sys.exit(main())
