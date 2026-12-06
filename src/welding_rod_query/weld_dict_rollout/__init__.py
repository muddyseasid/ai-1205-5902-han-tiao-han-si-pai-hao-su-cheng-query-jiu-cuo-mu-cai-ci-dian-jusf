"""M6: SQLite WAL optimistic-lock dictionary canary rollout and config_hash broadcast."""

from .contracts import (
    SPLIT_GROUP_BASELINE,
    SPLIT_GROUP_CANARY,
    CircuitBreakerEvaluation,
    RolloutRevisionRecord,
    RolloutState,
    RolloutTransitionResult,
    SplitRoutingDecision,
    VersionGroupMetrics,
    VersionProfile,
)
from .service import WeldDictRolloutService
from .split_router import resolve_routing_key, route_query, stable_bucket

__all__ = [
    "SPLIT_GROUP_BASELINE",
    "SPLIT_GROUP_CANARY",
    "CircuitBreakerEvaluation",
    "RolloutRevisionRecord",
    "RolloutState",
    "RolloutTransitionResult",
    "SplitRoutingDecision",
    "VersionGroupMetrics",
    "VersionProfile",
    "WeldDictRolloutService",
    "resolve_routing_key",
    "route_query",
    "stable_bucket",
]
