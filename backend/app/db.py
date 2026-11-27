from __future__ import annotations

import sqlite3
from contextlib import contextmanager

from app.config import DB_PATH


def connect() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, check_same_thread=False, timeout=10.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA busy_timeout = 10000")
    return conn


@contextmanager
def db():
    conn = connect()
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def init_schema(conn: sqlite3.Connection) -> None:
    conn.execute("PRAGMA journal_mode = WAL")
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS images (
          id INTEGER PRIMARY KEY,
          name TEXT NOT NULL,
          tag TEXT NOT NULL,
          pull_state TEXT NOT NULL,
          layers_done INTEGER NOT NULL DEFAULT 0,
          layers_total INTEGER NOT NULL DEFAULT 4,
          ready_at TEXT
        );
        CREATE TABLE IF NOT EXISTS pods (
          id INTEGER PRIMARY KEY,
          name TEXT NOT NULL,
          image_id INTEGER,
          run_state TEXT NOT NULL,
          sidecar TEXT,
          cpu_quota REAL NOT NULL DEFAULT 1.0,
          mem_quota_mb INTEGER NOT NULL DEFAULT 512,
          FOREIGN KEY(image_id) REFERENCES images(id)
        );
        CREATE TABLE IF NOT EXISTS start_orders (
          id INTEGER PRIMARY KEY,
          pod_id INTEGER NOT NULL,
          action TEXT NOT NULL,
          target_image_id INTEGER,
          status TEXT NOT NULL,
          note TEXT,
          created_at TEXT NOT NULL,
          FOREIGN KEY(pod_id) REFERENCES pods(id)
        );
        CREATE TABLE IF NOT EXISTS probes (
          id INTEGER PRIMARY KEY,
          pod_id INTEGER NOT NULL UNIQUE,
          color TEXT NOT NULL,
          fail_streak INTEGER NOT NULL DEFAULT 0,
          updated_at TEXT,
          FOREIGN KEY(pod_id) REFERENCES pods(id)
        );
        CREATE TABLE IF NOT EXISTS quotas (
          id INTEGER PRIMARY KEY CHECK (id = 1),
          cpu_used REAL NOT NULL,
          cpu_limit REAL NOT NULL,
          mem_used_mb INTEGER NOT NULL,
          mem_limit_mb INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS restart_policy (
          id INTEGER PRIMARY KEY CHECK (id = 1),
          mode TEXT NOT NULL,
          backoff_sec INTEGER NOT NULL DEFAULT 5
        );
        CREATE TABLE IF NOT EXISTS events (
          id INTEGER PRIMARY KEY,
          kind TEXT NOT NULL,
          ref TEXT,
          detail TEXT NOT NULL,
          at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS settings (
          key TEXT PRIMARY KEY,
          value TEXT NOT NULL
        );

        -- 关停信封：保存关停前快照与关停代次，是“关停是否已落库”的唯一闸门。
        CREATE TABLE IF NOT EXISTS shutdown_envelopes (
          id INTEGER PRIMARY KEY,
          envelope_no TEXT NOT NULL UNIQUE,
          pod_id INTEGER NOT NULL,
          epoch INTEGER NOT NULL,
          strategy TEXT NOT NULL,
          state TEXT NOT NULL,
          pre_snapshot_json TEXT NOT NULL,
          post_snapshot_json TEXT,
          error TEXT,
          cancel_requested INTEGER NOT NULL DEFAULT 0,
          cancel_probe_envelope_id INTEGER,
          fingerprint_id INTEGER,
          fingerprint_hash TEXT,
          created_ts REAL NOT NULL,
          completed_ts REAL,
          created_at TEXT NOT NULL,
          completed_at TEXT,
          UNIQUE(pod_id, epoch)
        );

        -- 探活信封：保留请求原色与按关停态/旧快照重放后的有效色。
        CREATE TABLE IF NOT EXISTS probe_envelopes (
          id INTEGER PRIMARY KEY,
          envelope_no TEXT NOT NULL UNIQUE,
          pod_id INTEGER NOT NULL,
          shutdown_envelope_id INTEGER,
          stack_id INTEGER,
          requested_color TEXT NOT NULL,
          requested_fail_streak INTEGER NOT NULL,
          effective_color TEXT,
          effective_fail_streak INTEGER,
          state TEXT NOT NULL,
          reason TEXT,
          result_json TEXT,
          created_ts REAL NOT NULL,
          settled_ts REAL,
          created_at TEXT NOT NULL,
          settled_at TEXT
        );

        -- 先后栈：未等到关停信封终态的探活先入栈，关停落库后按代次消化。
        CREATE TABLE IF NOT EXISTS sequence_stack (
          id INTEGER PRIMARY KEY,
          pod_id INTEGER NOT NULL,
          shutdown_envelope_id INTEGER NOT NULL,
          probe_envelope_id INTEGER NOT NULL UNIQUE,
          position INTEGER NOT NULL,
          state TEXT NOT NULL,
          deadline_ts REAL,
          outcome_json TEXT,
          created_ts REAL NOT NULL,
          resolved_ts REAL,
          created_at TEXT NOT NULL,
          resolved_at TEXT,
          UNIQUE(shutdown_envelope_id, position)
        );

        -- 双痕迹/栈超时补偿记录；业务当前态必须能由它和关停前快照核回。
        CREATE TABLE IF NOT EXISTS race_rollbacks (
          id INTEGER PRIMARY KEY,
          rollback_no TEXT NOT NULL UNIQUE,
          pod_id INTEGER NOT NULL,
          kind TEXT NOT NULL,
          shutdown_envelope_id INTEGER,
          trigger_probe_envelope_id INTEGER,
          pre_snapshot_json TEXT NOT NULL,
          detail_json TEXT NOT NULL,
          state TEXT NOT NULL,
          fingerprint_hash TEXT,
          created_ts REAL NOT NULL,
          created_at TEXT NOT NULL
        );

        -- 对读屏指纹格：一格绑定关停信封、探活信封、先后栈与补偿记录。
        CREATE TABLE IF NOT EXISTS read_fingerprints (
          id INTEGER PRIMARY KEY,
          cell_no TEXT NOT NULL UNIQUE,
          pod_id INTEGER NOT NULL UNIQUE,
          state TEXT NOT NULL,
          verdict TEXT NOT NULL,
          canonical_json TEXT NOT NULL,
          fingerprint_hash TEXT NOT NULL,
          shutdown_envelope_id INTEGER,
          probe_envelope_id INTEGER,
          stack_id INTEGER,
          rollback_id INTEGER,
          replay_count INTEGER NOT NULL DEFAULT 0,
          last_replayed_at TEXT,
          updated_ts REAL NOT NULL,
          updated_at TEXT NOT NULL
        );

        CREATE INDEX IF NOT EXISTS idx_shutdown_pod_state
          ON shutdown_envelopes(pod_id, state);
        CREATE INDEX IF NOT EXISTS idx_probe_env_pod
          ON probe_envelopes(pod_id, id);
        CREATE INDEX IF NOT EXISTS idx_stack_shutdown
          ON sequence_stack(shutdown_envelope_id, state, position);
        CREATE INDEX IF NOT EXISTS idx_rollback_pod
          ON race_rollbacks(pod_id, id);
        """
    )
    conn.commit()
