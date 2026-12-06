"""SQLite WAL BEGIN IMMEDIATE optimistic-lock repository for dictionary rollout."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from welding_rod_query.core import (
    OptimisticLockConflictError,
    WeldSqliteStore,
    compute_dictionary_config_hash,
    write_json_atomic,
)

from .contracts import RolloutRevisionRecord, RolloutState, VersionProfile

_ACTIVE_SLOT = "primary_welding_dict"
_DEFAULT_SALT = "weld-dict-split-2026"
_DEFAULT_BREAKER = {
    "max_block_rate": 0.4,
    "max_no_available_rate": 0.3,
    "min_canary_samples": 5,
}


def dictionary_config_hash(policy_payload: dict[str, Any]) -> str:
    """Content-only dictionary hash (routing knobs excluded); delegates to core."""
    return compute_dictionary_config_hash(policy_payload)


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _load_profile(raw: str | None) -> VersionProfile | None:
    if not raw:
        return None
    payload = json.loads(raw)
    return VersionProfile(
        version_tag=str(payload["version_tag"]),
        config_hash=str(payload["config_hash"]),
        canary_percent=int(payload["canary_percent"]),
        status=str(payload["status"]),
        policy_payload=dict(payload["policy_payload"]),
    )


def _row_to_state(row: Any, journal_mode: str, breaker_config: dict[str, Any]) -> RolloutState:
    baseline = _load_profile(row["baseline_json"])
    canary = _load_profile(row["canary_json"])
    policy_payload = json.loads(row["policy_json"])
    salt = str(row["routing_salt"] or _DEFAULT_SALT)
    stored_breaker_raw = row["circuit_breaker_json"] if "circuit_breaker_json" in row.keys() else None
    breaker = dict(json.loads(stored_breaker_raw)) if stored_breaker_raw else dict(breaker_config)

    # Legacy rows predate dual-version storage: synthesize a baseline profile
    # from the single active dictionary so existing databases keep serving.
    if baseline is None:
        baseline = VersionProfile(
            version_tag=str(row["version_tag"]),
            config_hash=str(row["config_hash"]),
            canary_percent=0,
            status=str(row["status"]),
            policy_payload=dict(policy_payload),
        )

    return RolloutState(
        revision=int(row["revision"]),
        version_tag=str(row["version_tag"]),
        config_hash=str(row["config_hash"]),
        canary_percent=int(row["canary_percent"]),
        status=str(row["status"]),
        policy_payload=policy_payload,
        updated_at=str(row["updated_at"]),
        journal_mode=journal_mode,
        baseline=baseline,
        canary=canary,
        routing_salt=salt,
        circuit_breaker_config=breaker,
    )


def ensure_baseline_revision(
    store: WeldSqliteStore,
    baseline_policy: dict[str, Any],
    routing_salt: str = _DEFAULT_SALT,
    circuit_breaker_config: dict[str, Any] | None = None,
) -> RolloutState:
    """Seed revision 1 with baseline dictionary policy if active slot does not yet exist."""
    breaker_config = dict(_DEFAULT_BREAKER)
    if circuit_breaker_config:
        breaker_config.update(circuit_breaker_config)
    now = _now_iso()
    version_tag = str(baseline_policy.get("version_tag", "dict-v2026.12.01-base"))
    canary_pct = int(baseline_policy.get("canary_percent", 0))
    cfg_hash = dictionary_config_hash(baseline_policy)
    policy_json = json.dumps(baseline_policy, ensure_ascii=False, sort_keys=True)
    baseline_profile = VersionProfile(
        version_tag=version_tag,
        config_hash=cfg_hash,
        canary_percent=0,
        status="BASELINE_ACTIVE",
        policy_payload=dict(baseline_policy),
    )
    breaker_json = json.dumps(breaker_config, sort_keys=True)

    with store.begin_immediate() as conn:
        row = conn.execute(
            """
            SELECT revision, version_tag, config_hash, canary_percent, status, policy_json,
                   updated_at, baseline_json, canary_json, routing_salt, circuit_breaker_json
            FROM dict_active_state
            WHERE slot_key = ?
            """,
            (_ACTIVE_SLOT,),
        ).fetchone()
        if row is not None:
            return _row_to_state(row, store.read_journal_mode(), breaker_config)

        conn.execute(
            """
            INSERT INTO dict_active_state (
                slot_key, revision, version_tag, config_hash,
                canary_percent, status, policy_json, updated_at,
                baseline_json, canary_json, routing_salt, circuit_breaker_json
            ) VALUES (?, 1, ?, ?, ?, 'BASELINE_ACTIVE', ?, ?, ?, NULL, ?, ?)
            """,
            (
                _ACTIVE_SLOT,
                version_tag,
                cfg_hash,
                canary_pct,
                policy_json,
                now,
                json.dumps(baseline_profile.to_dict(), ensure_ascii=False, sort_keys=True),
                routing_salt,
                breaker_json,
            ),
        )
        conn.execute(
            """
            INSERT INTO dict_rollout_revisions (
                revision, parent_revision, action, version_tag, config_hash,
                canary_percent, policy_json, operator, reason, created_at
            ) VALUES (1, 0, 'INIT_BASELINE', ?, ?, ?, ?, 'system', 'initial baseline seed', ?)
            """,
            (version_tag, cfg_hash, canary_pct, policy_json, now),
        )

    return RolloutState(
        revision=1,
        version_tag=version_tag,
        config_hash=cfg_hash,
        canary_percent=canary_pct,
        status="BASELINE_ACTIVE",
        policy_payload=dict(baseline_policy),
        updated_at=now,
        journal_mode=store.read_journal_mode(),
        baseline=baseline_profile,
        canary=None,
        routing_salt=routing_salt,
        circuit_breaker_config=breaker_config,
    )


def apply_revision_transition(
    store: WeldSqliteStore,
    expected_revision: int,
    action: str,
    baseline_profile: VersionProfile,
    canary_profile: VersionProfile | None,
    status: str,
    operator: str,
    reason: str,
    target_modules: tuple[str, ...],
    routing_salt: str = _DEFAULT_SALT,
    circuit_breaker_config: dict[str, Any] | None = None,
) -> tuple[RolloutState, int]:
    """Perform optimistic-lock revision increment inside BEGIN IMMEDIATE transaction."""
    breaker_config = dict(_DEFAULT_BREAKER)
    if circuit_breaker_config:
        breaker_config.update(circuit_breaker_config)

    canary_percent = canary_profile.canary_percent if canary_profile is not None else 0
    if not (0 <= canary_percent <= 100):
        raise ValueError(f"canary_percent must be between 0 and 100, got {canary_percent}")

    now = _now_iso()
    # Top-level row describes the canary policy when one is live, otherwise baseline.
    primary = canary_profile if canary_profile is not None else baseline_profile
    policy_json = json.dumps(primary.policy_payload, ensure_ascii=False, sort_keys=True)
    breaker_json = json.dumps(breaker_config, sort_keys=True)

    with store.begin_immediate() as conn:
        current = conn.execute(
            "SELECT revision FROM dict_active_state WHERE slot_key = ?",
            (_ACTIVE_SLOT,),
        ).fetchone()
        if current is None:
            raise OptimisticLockConflictError(expected_revision, 0, "Active rollout slot uninitialized")
        actual_rev = int(current["revision"])
        if actual_rev != expected_revision:
            raise OptimisticLockConflictError(expected_revision, actual_rev)

        next_rev = actual_rev + 1
        conn.execute(
            """
            UPDATE dict_active_state
            SET revision = ?, version_tag = ?, config_hash = ?,
                canary_percent = ?, status = ?, policy_json = ?, updated_at = ?,
                baseline_json = ?, canary_json = ?, routing_salt = ?, circuit_breaker_json = ?
            WHERE slot_key = ?
            """,
            (
                next_rev,
                primary.version_tag,
                primary.config_hash,
                canary_percent,
                status,
                policy_json,
                now,
                json.dumps(baseline_profile.to_dict(), ensure_ascii=False, sort_keys=True),
                json.dumps(canary_profile.to_dict(), ensure_ascii=False, sort_keys=True)
                if canary_profile is not None
                else None,
                routing_salt,
                breaker_json,
                _ACTIVE_SLOT,
            ),
        )
        conn.execute(
            """
            INSERT INTO dict_rollout_revisions (
                revision, parent_revision, action, version_tag, config_hash,
                canary_percent, policy_json, operator, reason, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                next_rev,
                actual_rev,
                action,
                primary.version_tag,
                primary.config_hash,
                canary_percent,
                policy_json,
                operator,
                reason,
                now,
            ),
        )
        for mod_name in target_modules:
            conn.execute(
                """
                INSERT INTO cache_invalidation_events (
                    revision, config_hash, version_tag, target_module, status, created_at
                ) VALUES (?, ?, ?, ?, 'BROADCASTED', ?)
                """,
                (next_rev, primary.config_hash, primary.version_tag, mod_name, now),
            )

    new_state = RolloutState(
        revision=next_rev,
        version_tag=primary.version_tag,
        config_hash=primary.config_hash,
        canary_percent=canary_percent,
        status=status,
        policy_payload=dict(primary.policy_payload),
        updated_at=now,
        journal_mode=store.read_journal_mode(),
        baseline=baseline_profile,
        canary=canary_profile,
        routing_salt=routing_salt,
        circuit_breaker_config=breaker_config,
    )
    return new_state, actual_rev


def fetch_revision_history(store: WeldSqliteStore, limit: int = 20) -> list[RolloutRevisionRecord]:
    """Read revision audit trail ordered newest first."""
    conn = store.connect()
    try:
        rows = conn.execute(
            """
            SELECT revision, parent_revision, action, version_tag, config_hash,
                   canary_percent, operator, reason, created_at
            FROM dict_rollout_revisions
            ORDER BY revision DESC
            LIMIT ?
            """,
            (int(limit),),
        ).fetchall()
    finally:
        conn.close()

    return [
        RolloutRevisionRecord(
            revision=int(r["revision"]),
            parent_revision=int(r["parent_revision"]),
            action=str(r["action"]),
            version_tag=str(r["version_tag"]),
            config_hash=str(r["config_hash"]),
            canary_percent=int(r["canary_percent"]),
            operator=str(r["operator"]),
            reason=str(r["reason"]),
            created_at=str(r["created_at"]),
        )
        for r in rows
    ]


def fetch_baseline_policy_row(store: WeldSqliteStore) -> dict[str, Any]:
    """Load revision 1 baseline policy payload from SQLite revision history."""
    conn = store.connect()
    try:
        row = conn.execute(
            "SELECT policy_json FROM dict_rollout_revisions WHERE revision = 1"
        ).fetchone()
    finally:
        conn.close()
    if row is None:
        return {}
    return dict(json.loads(row["policy_json"]))


def write_rollout_snapshot(store: WeldSqliteStore, state: RolloutState) -> Path:
    """Persist atomic JSON copy of active rollout state alongside SQLite DB."""
    snapshot_path = store.db_path.parent / "rollout_active_snapshot.json"
    return write_json_atomic(snapshot_path, state.to_dict())
