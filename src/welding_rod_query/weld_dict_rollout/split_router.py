"""Deterministic stable split router for concurrent dual-dictionary serving.

Routing is a fixed hash of a stable identity (welder/device/session key). The
same identity always lands in the same bucket, so a welder refreshing a query
keeps the same dictionary version instead of being re-routed per request. The
routing percentage only changes bucket boundaries; it never moves an identity
that stays on its side of the boundary.
"""

from __future__ import annotations

import hashlib

from .contracts import (
    SPLIT_GROUP_BASELINE,
    SPLIT_GROUP_CANARY,
    VersionProfile,
)

DEFAULT_BUCKET_SPACE = 10_000


def stable_bucket(routing_key: str, salt: str, bucket_space: int = DEFAULT_BUCKET_SPACE) -> int:
    """Map a routing identity deterministically into ``[0, bucket_space)``."""
    if bucket_space <= 0:
        raise ValueError("bucket_space must be positive")
    digest = hashlib.sha256(f"{salt}:{routing_key}".encode("utf-8")).digest()
    return int.from_bytes(digest[:8], "big") % bucket_space


def resolve_routing_key(
    routing_key: str | None,
    raw_query: str,
    trace_id: str | None = None,
) -> str:
    """Pick a stable routing identity.

    Explicit caller-supplied keys (welder/device/session) win; otherwise the
    raw query text is used so identical refreshes stay pinned. An empty input
    falls back to the trace id so routing remains reproducible within a query.
    """
    explicit = (routing_key or "").strip()
    if explicit:
        return explicit
    query_key = (raw_query or "").strip()
    if query_key:
        return f"query:{query_key}"
    if trace_id:
        return f"trace:{trace_id}"
    return "anonymous"


def route_query(
    routing_key: str,
    canary_percent: int,
    baseline: VersionProfile,
    canary: VersionProfile | None,
    salt: str,
    bucket_space: int = DEFAULT_BUCKET_SPACE,
) -> tuple[str, VersionProfile, int]:
    """Return ``(split_group, chosen_version_profile, bucket)`` for one query.

    A zero or negative canary percentage forces every query onto baseline,
    which is the core fix: publishing a new dictionary at 0% cannot leak it
    into production traffic.
    """
    if not (0 <= canary_percent <= 100):
        raise ValueError(f"canary_percent must be between 0 and 100, got {canary_percent}")
    bucket = stable_bucket(routing_key, salt, bucket_space)
    canary_cutoff = bucket_space * canary_percent // 100

    if canary is not None and canary_percent > 0 and bucket < canary_cutoff:
        return SPLIT_GROUP_CANARY, canary, bucket
    return SPLIT_GROUP_BASELINE, baseline, bucket
