"""SQLite WAL persistence, BEGIN IMMEDIATE optimistic lock, and atomic JSON IO."""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import tempfile
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator


class OptimisticLockConflictError(RuntimeError):
    """Raised when a BEGIN IMMEDIATE revision update observes a stale revision."""

    def __init__(self, expected_revision: int, actual_revision: int, message: str = "") -> None:
        self.expected_revision = expected_revision
        self.actual_revision = actual_revision
        detail = message or (
            f"Optimistic lock conflict: expected revision {expected_revision}, "
            f"actual revision {actual_revision}"
        )
        super().__init__(detail)


class ConfigHashMismatchError(RuntimeError):
    """Raised when a downstream module receives a stale dictionary config_hash."""

    def __init__(self, expected_hash: str, actual_hash: str, module_name: str) -> None:
        self.expected_hash = expected_hash
        self.actual_hash = actual_hash
        self.module_name = module_name
        super().__init__(
            f"[{module_name}] config_hash mismatch: expected={expected_hash}, active={actual_hash}"
        )


def project_root_path() -> Path:
    """Resolve repository root directory from package location."""
    return Path(__file__).resolve().parents[3]


def load_project_json(relative_path: str) -> Any:
    """Load JSON artifact from configs/ or sample_data/ relative to repository root."""
    target = project_root_path() / relative_path
    with target.open("r", encoding="utf-8") as fh:
        return json.load(fh)


def resolve_db_path(explicit_path: str | Path | None = None) -> Path:
    """Determine SQLite database file path from explicit arg or WELD_DB_PATH env."""
    if explicit_path is not None:
        path = Path(explicit_path)
    else:
        env_val = os.environ.get("WELD_DB_PATH", "").strip()
        if env_val:
            path = Path(env_val)
        else:
            path = project_root_path() / "var" / "welding_query.db"
    path.parent.mkdir(parents=True, exist_ok=True)
    return path


def compute_config_hash(payload: dict[str, Any]) -> str:
    """Compute canonical SHA-256 hex digest for dictionary policy snapshots."""
    canonical = json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]


# Routing-only knobs describe traffic allocation rather than dictionary
# content, so they must never change the hash that identifies a dictionary.
DICTIONARY_ROUTING_ONLY_KEYS = frozenset({"canary_percent"})


def compute_dictionary_config_hash(payload: dict[str, Any]) -> str:
    """Compute the content-only dictionary hash, excluding routing-only fields.

    Keeping routing knobs (e.g. ``canary_percent``) out of the hash means the
    same dictionary keeps one stable fingerprint across different split
    percentages, while M3/M4/M7 and M6 all derive the identical baseline hash.
    """
    content = {k: v for k, v in payload.items() if k not in DICTIONARY_ROUTING_ONLY_KEYS}
    return compute_config_hash(content)


def write_json_atomic(target_path: str | Path, payload: Any) -> Path:
    """Atomically write JSON via same-directory tempfile + fsync + os.replace."""
    dest = Path(target_path)
    dest.parent.mkdir(parents=True, exist_ok=True)
    serialized = json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    fd, tmp_name = tempfile.mkstemp(prefix=f".{dest.stem}_", suffix=".tmp", dir=str(dest.parent))
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(serialized)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, dest)
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
        raise
    return dest


def utc_now_iso() -> str:
    """Return ISO-8601 UTC timestamp string."""
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


class WeldSqliteStore:
    """Thread-safe SQLite WAL store managing rollout revisions and audit ledger."""

    def __init__(self, db_path: str | Path | None = None) -> None:
        self.db_path = resolve_db_path(db_path)
        self.ensure_schema()

    def connect(self) -> sqlite3.Connection:
        """Open a SQLite connection configured with WAL mode and busy timeout."""
        conn = sqlite3.connect(
            str(self.db_path),
            timeout=10.0,
            isolation_level=None,
            check_same_thread=False,
        )
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA foreign_keys=ON")
        conn.execute("PRAGMA busy_timeout=5000")
        return conn

    @contextmanager
    def begin_immediate(self) -> Iterator[sqlite3.Connection]:
        """Execute transactional work inside SQLite BEGIN IMMEDIATE lock."""
        conn = self.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            yield conn
            conn.execute("COMMIT")
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()

    def ensure_schema(self) -> None:
        """Initialize rollout revision, active state, audit ledger, and invalidation tables."""
        conn = self.connect()
        try:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS dict_active_state (
                    slot_key TEXT PRIMARY KEY,
                    revision INTEGER NOT NULL,
                    version_tag TEXT NOT NULL,
                    config_hash TEXT NOT NULL,
                    canary_percent INTEGER NOT NULL,
                    status TEXT NOT NULL,
                    policy_json TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    baseline_json TEXT,
                    canary_json TEXT,
                    routing_salt TEXT,
                    circuit_breaker_json TEXT
                );

                CREATE TABLE IF NOT EXISTS dict_rollout_revisions (
                    revision INTEGER PRIMARY KEY,
                    parent_revision INTEGER NOT NULL,
                    action TEXT NOT NULL,
                    version_tag TEXT NOT NULL,
                    config_hash TEXT NOT NULL,
                    canary_percent INTEGER NOT NULL,
                    policy_json TEXT NOT NULL,
                    operator TEXT NOT NULL,
                    reason TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS cache_invalidation_events (
                    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    revision INTEGER NOT NULL,
                    config_hash TEXT NOT NULL,
                    version_tag TEXT NOT NULL,
                    target_module TEXT NOT NULL,
                    status TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS audit_ledger_entries (
                    trace_id TEXT PRIMARY KEY,
                    raw_query TEXT NOT NULL,
                    canonical_grade TEXT NOT NULL,
                    service_temp_c INTEGER NOT NULL,
                    config_hash TEXT NOT NULL,
                    version_tag TEXT NOT NULL,
                    split_group TEXT NOT NULL DEFAULT 'baseline',
                    routing_key TEXT NOT NULL DEFAULT '',
                    no_available_filler INTEGER NOT NULL DEFAULT 0,
                    selected_codes_json TEXT NOT NULL,
                    blocked_tickets_count INTEGER NOT NULL,
                    ood_rejected INTEGER NOT NULL,
                    free_energy REAL NOT NULL,
                    payload_json TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );
                """
            )
            self._migrate_ledger_columns(conn)
        finally:
            conn.close()

    def _migrate_ledger_columns(self, conn: sqlite3.Connection) -> None:
        """Add split-routing columns to databases created before dual-version rollout."""
        existing = {row["name"] for row in conn.execute("PRAGMA table_info(audit_ledger_entries)")}
        additions = (
            ("split_group", "TEXT NOT NULL DEFAULT 'baseline'"),
            ("routing_key", "TEXT NOT NULL DEFAULT ''"),
            ("no_available_filler", "INTEGER NOT NULL DEFAULT 0"),
        )
        for column_name, column_ddl in additions:
            if column_name not in existing:
                conn.execute(
                    f"ALTER TABLE audit_ledger_entries ADD COLUMN {column_name} {column_ddl}"
                )

        state_cols = {row["name"] for row in conn.execute("PRAGMA table_info(dict_active_state)")}
        state_additions = (
            ("baseline_json", "TEXT"),
            ("canary_json", "TEXT"),
            ("routing_salt", "TEXT"),
            ("circuit_breaker_json", "TEXT"),
        )
        for column_name, column_ddl in state_additions:
            if column_name not in state_cols:
                conn.execute(
                    f"ALTER TABLE dict_active_state ADD COLUMN {column_name} {column_ddl}"
                )

    def read_journal_mode(self) -> str:
        """Return active SQLite journal_mode pragma string."""
        conn = self.connect()
        try:
            row = conn.execute("PRAGMA journal_mode").fetchone()
            return str(row[0]).lower() if row else ""
        finally:
            conn.close()
