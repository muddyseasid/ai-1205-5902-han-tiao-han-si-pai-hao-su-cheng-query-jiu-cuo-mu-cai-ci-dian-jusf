"""Public service facade for M3 filler_alias_graph."""

from __future__ import annotations

import threading
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any, Iterable, Iterator

from welding_rod_query.base_metal_norm import BaseMetalNormService, NormalizedBaseMetal
from welding_rod_query.core import (
    ConfigHashMismatchError,
    compute_dictionary_config_hash,
    load_project_json,
)
from welding_rod_query.electrode_code_lexer import ElectrodeLexerService, LexerResult

from .alias_rewriter import DirectedAliasEdge, condense_cycles_to_dag, constrained_beam_search
from .contracts import (
    BrokenCycleRecord,
    FillerMetalSpec,
    RewriteCandidate,
    RewriteGraphResult,
)


@dataclass
class _VersionBundle:
    """Compiled alias DAG and rewrite cache for one dictionary config_hash."""

    version_tag: str
    extra_edges: list[DirectedAliasEdge]
    dag_adj: dict[str, list[DirectedAliasEdge]]
    node_to_anchor: dict[str, str]
    broken_cycles: list[BrokenCycleRecord]
    query_cache: dict[tuple[str, tuple[str, ...], str, bool], RewriteGraphResult]


class FillerAliasGraphService:
    """Manages cycle-free alias graph rewriting with concurrent version registries.

    Multiple dictionary versions coexist; each query is bound to exactly one
    ``config_hash`` for its whole rewrite, so baseline and canary traffic never
    share a compiled DAG or rewrite cache.
    """

    def __init__(
        self,
        initial_config_hash: str | None = None,
        initial_version_tag: str | None = None,
        beam_width: int | None = None,
        max_hops: int | None = None,
    ) -> None:
        defaults: dict[str, Any] = load_project_json("configs/welding_defaults.json")
        policies: dict[str, Any] = load_project_json("configs/welding_policies.json")
        catalog: dict[str, Any] = load_project_json("sample_data/filler_metal_catalog.json")

        self.beam_width = int(beam_width if beam_width is not None else defaults.get("beam_width", 4))
        self.max_hops = int(max_hops if max_hops is not None else defaults.get("max_rewrite_hops", 4))
        self._hydrogen_ranks = {
            str(k): int(v) for k, v in defaults.get("hydrogen_tier_ranks", {}).items()
        }

        self._specs: dict[str, FillerMetalSpec] = {}
        self._alias_to_spec: dict[str, FillerMetalSpec] = {}
        self._base_edges: list[DirectedAliasEdge] = []
        self._load_catalog(catalog)

        baseline_policy = dict(policies.get("baseline_policy", {}))
        baseline_tag = initial_version_tag or str(
            baseline_policy.get("version_tag", defaults.get("active_version", "base"))
        )
        baseline_hash = initial_config_hash or compute_dictionary_config_hash(baseline_policy)

        self._registry: dict[str, _VersionBundle] = {}
        self._default_config_hash = baseline_hash
        self._local = threading.local()
        self._register_bundle(
            config_hash=baseline_hash,
            version_tag=baseline_tag,
            extra_aliases=baseline_policy.get("extra_aliases", []),
        )

    def _load_catalog(self, catalog: dict[str, Any]) -> None:
        for entry in catalog.get("filler_metals", []):
            h_class = str(entry["hydrogen_class"])
            spec = FillerMetalSpec(
                code=str(entry["code"]),
                standard=str(entry["standard"]),
                process=str(entry["process"]),
                coating=str(entry["coating"]),
                hydrogen_class=h_class,
                hydrogen_rank=self._hydrogen_ranks.get(h_class, 0),
                diffusible_hydrogen_ml=float(entry["diffusible_hydrogen_ml"]),
                min_tensile_mpa=int(entry["min_tensile_mpa"]),
                min_yield_mpa=int(entry["min_yield_mpa"]),
                impact_kv2_by_temp={str(k): float(v) for k, v in entry["impact_kv2_by_temp"].items()},
                aliases=tuple(str(a) for a in entry.get("aliases", [])),
            )
            self._specs[spec.code] = spec
            self._alias_to_spec[spec.code] = spec
            for alias in spec.aliases:
                self._alias_to_spec[alias] = spec
                self._base_edges.append(
                    DirectedAliasEdge(source=alias, target=spec.code, weight=0.95, relation="catalog_alias")
                )

        for raw_edge in catalog.get("alias_directed_edges", []):
            src, dst, weight, rel = raw_edge
            self._base_edges.append(
                DirectedAliasEdge(source=str(src), target=str(dst), weight=float(weight), relation=str(rel))
            )

    def _build_bundle(
        self,
        version_tag: str,
        extra_aliases: Iterable[Any],
    ) -> _VersionBundle:
        extra_edges = [
            DirectedAliasEdge(source=str(pair[0]), target=str(pair[1]), weight=0.97, relation="canary_alias")
            for pair in extra_aliases
            if len(pair) == 2
        ]
        all_edges = self._base_edges + extra_edges
        dag_adj, node_to_anchor, broken = condense_cycles_to_dag(all_edges, self._alias_to_spec)
        return _VersionBundle(
            version_tag=version_tag,
            extra_edges=extra_edges,
            dag_adj=dag_adj,
            node_to_anchor=node_to_anchor,
            broken_cycles=broken,
            query_cache={},
        )

    def _register_bundle(
        self,
        config_hash: str,
        version_tag: str,
        extra_aliases: Iterable[Any],
    ) -> _VersionBundle:
        bundle = self._build_bundle(version_tag, extra_aliases)
        self._registry[config_hash] = bundle
        return bundle

    def _binding_stack(self) -> list[str]:
        stack = getattr(self._local, "bound_hashes", None)
        if stack is None:
            stack = []
            self._local.bound_hashes = stack
        return stack

    def _current_hash(self) -> str:
        stack = self._binding_stack()
        if stack:
            return stack[-1]
        return self._default_config_hash

    def _current_bundle(self) -> tuple[str, _VersionBundle]:
        config_hash = self._current_hash()
        bundle = self._registry.get(config_hash)
        if bundle is None:
            raise ConfigHashMismatchError(
                expected_hash=config_hash,
                actual_hash=self._default_config_hash,
                module_name="filler_alias_graph",
            )
        return config_hash, bundle

    @contextmanager
    def bind_version(self, config_hash: str) -> Iterator[None]:
        """Bind all rewrite work inside the context to one dictionary version."""
        if config_hash not in self._registry:
            raise ConfigHashMismatchError(
                expected_hash=config_hash,
                actual_hash=self._default_config_hash,
                module_name="filler_alias_graph",
            )
        stack = self._binding_stack()
        stack.append(config_hash)
        try:
            yield
        finally:
            stack.pop()

    def registered_versions(self) -> tuple[str, ...]:
        """Return config_hashes of all dictionary versions currently available."""
        return tuple(sorted(self._registry))

    @property
    def active_config_hash(self) -> str:
        """Return currently bound dictionary config_hash (thread-aware)."""
        return self._current_hash()

    @property
    def version_tag(self) -> str:
        """Return currently bound dictionary version tag."""
        return self._current_bundle()[1].version_tag

    @property
    def cache_size(self) -> int:
        """Return number of cached rewrite graph responses for the bound version."""
        return len(self._current_bundle()[1].query_cache)

    def list_specs(self) -> list[FillerMetalSpec]:
        """Return all registered standard filler metal specs."""
        return [self._specs[k] for k in sorted(self._specs)]

    def invalidate_on_config_change(
        self,
        new_config_hash: str,
        version_tag: str,
        extra_aliases: Iterable[tuple[str, str]] | None = None,
    ) -> dict[str, object]:
        """Recompile the DAG for new config_hash, evict its cache, and pin it as default."""
        old_hash = self._default_config_hash
        existing = self._registry.get(new_config_hash)
        evicted = len(existing.query_cache) if existing is not None else 0
        self._register_bundle(
            config_hash=new_config_hash,
            version_tag=version_tag,
            extra_aliases=extra_aliases or (),
        )
        self._default_config_hash = new_config_hash
        return {
            "module": "filler_alias_graph",
            "old_config_hash": old_hash,
            "new_config_hash": new_config_hash,
            "version_tag": version_tag,
            "evicted_entries": evicted,
        }

    def register_version(
        self,
        config_hash: str,
        version_tag: str,
        extra_aliases: Iterable[tuple[str, str]] | None = None,
    ) -> dict[str, object]:
        """Compile and retain a dictionary version without disturbing the default binding."""
        already_present = config_hash in self._registry
        self._register_bundle(
            config_hash=config_hash,
            version_tag=version_tag,
            extra_aliases=extra_aliases or (),
        )
        return {
            "module": "filler_alias_graph",
            "config_hash": config_hash,
            "version_tag": version_tag,
            "replaced_existing": already_present,
            "registered_versions": list(self.registered_versions()),
        }

    def rewrite_query(
        self,
        lexer_result: LexerResult,
        base_metal: NormalizedBaseMetal,
        expected_config_hash: str | None = None,
    ) -> RewriteGraphResult:
        """Expand filler hints across the bound version's cycle-free DAG."""
        config_hash, bundle = self._current_bundle()
        if expected_config_hash is not None and expected_config_hash != config_hash:
            raise ConfigHashMismatchError(
                expected_hash=expected_config_hash,
                actual_hash=config_hash,
                module_name="filler_alias_graph",
            )

        seeds = list(lexer_result.extracted_filler_hints)
        if not seeds and base_metal.matched:
            seeds = ["E7018"] if base_metal.yield_mpa < 440 else ["E8018-G"]

        require_low_hydrogen = base_metal.matched and (
            base_metal.yield_mpa >= 355 and base_metal.default_impact_temp_c <= -20
        ) or any(
            (self._alias_to_spec.get(s) and self._alias_to_spec[s].hydrogen_rank >= 2)
            for s in seeds
        )

        cache_key = (
            config_hash,
            tuple(seeds),
            base_metal.canonical_grade,
            bool(require_low_hydrogen),
        )
        cached = bundle.query_cache.get(cache_key)
        if cached is not None:
            return RewriteGraphResult(
                config_hash=cached.config_hash,
                version_tag=cached.version_tag,
                seed_terms=cached.seed_terms,
                canonical_metal=cached.canonical_metal,
                scc_cycles_broken=cached.scc_cycles_broken,
                blocked_downgrades=cached.blocked_downgrades,
                candidates=cached.candidates,
                cache_hit=True,
            )

        best_paths, blocked = constrained_beam_search(
            seeds=seeds,
            dag_adj=bundle.dag_adj,
            node_to_anchor=bundle.node_to_anchor,
            alias_to_spec=self._alias_to_spec,
            beam_width=self.beam_width,
            max_hops=self.max_hops,
            require_low_hydrogen=require_low_hydrogen,
        )

        # Ensure suitable base-metal compliant fallback candidates are ranked when beam is narrow
        if base_metal.matched and len(best_paths) < 2:
            for spec in self._specs.values():
                if spec.code in best_paths:
                    continue
                if require_low_hydrogen and spec.hydrogen_rank == 0:
                    continue
                if spec.min_yield_mpa >= base_metal.yield_mpa - 20:
                    best_paths[spec.code] = ((spec.code,), 0.62, 0)

        candidates: list[RewriteCandidate] = []
        for code, (path_nodes, path_score, hops) in best_paths.items():
            spec = self._specs[code]
            lex_sim = min(1.0, path_score)
            yield_gap = spec.min_yield_mpa - base_metal.yield_mpa
            if yield_gap >= 0:
                met_fit = max(0.5, 1.0 - min(0.4, yield_gap / 300.0))
            else:
                met_fit = max(0.1, 0.7 + yield_gap / 200.0)
            candidates.append(
                RewriteCandidate(
                    code=code,
                    spec=spec,
                    path_nodes=path_nodes,
                    path_score=path_score,
                    lexical_similarity=lex_sim,
                    metallurgical_fit=met_fit,
                    hop_count=hops,
                )
            )

        candidates.sort(key=lambda c: (-c.path_score, -c.metallurgical_fit, c.code))
        result = RewriteGraphResult(
            config_hash=config_hash,
            version_tag=bundle.version_tag,
            seed_terms=tuple(seeds),
            canonical_metal=base_metal.canonical_grade,
            scc_cycles_broken=tuple(bundle.broken_cycles),
            blocked_downgrades=tuple(blocked),
            candidates=tuple(candidates),
            cache_hit=False,
        )
        bundle.query_cache[cache_key] = result
        return result

    def rewrite_text_direct(
        self,
        raw_query: str,
        base_metal_raw: str = "",
        expected_config_hash: str | None = None,
    ) -> RewriteGraphResult:
        """Convenience entrypoint executing M1+M2+M3 for standalone graph inspection."""
        lexer = ElectrodeLexerService()
        metal_norm = BaseMetalNormService()
        lex_res = lexer.tokenize(raw_query)
        target_metal = base_metal_raw or (lex_res.extracted_metal_hints[0] if lex_res.extracted_metal_hints else "")
        metal_res = metal_norm.normalize(target_metal)
        return self.rewrite_query(lex_res, metal_res, expected_config_hash=expected_config_hash)
