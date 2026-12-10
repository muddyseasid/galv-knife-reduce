"""Cross-grade mixed packing: adjudication, group-isolated reduction, WAL reconciliation."""

from __future__ import annotations

import hashlib
import json
import math
import os
import random
import re
import tempfile
import time
import tracemalloc
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Mapping, Sequence

from ..airknife_shard_agg.dto import ShardAggregateBatch, ZoneShardAccumulator
from ..airknife_shard_agg.facade import AirKnifeShardAggregator
from ..coating_param_step.facade import CoatingParamStepper
from ..galv_policy_store.dto import (
    GalvPolicyVersion,
    MixedPackCommit,
)
from ..galv_policy_store.facade import GalvPolicyStore
from ..strip_coil_intake.dto import CoilGaugeFrame, FrameRejectReason, IntakeConfig
from ..strip_coil_intake.facade import StripCoilIntakeService
from .dto import (
    CoilPackingItem,
    GradeProfile,
    MixedPackingReport,
    MixedPackingValidationError,
    MixedGradeScenario,
    MixedPackingVerificationReport,
    PackingAdjudicationConfig,
    PackingDecision,
    PackingOptionScore,
    PackingStrategy,
    ReconciliationReport,
    GroupPackingResult,
    default_grade_catalog,
    normalize_strategy,
)


def _clamp01(value: float) -> float:
    return max(0.0, min(1.0, float(value)))


class PackingAdjudicator:
    """Deterministic pack-vs-split adjudicator with transparent metrics and written basis."""

    def adjudicate(
        self,
        items: Sequence[CoilPackingItem],
        config: PackingAdjudicationConfig | None = None,
        catalog: Mapping[str, GradeProfile] | None = None,
        evidence: Mapping[str, Any] | None = None,
        now_ms: int | None = None,
    ) -> PackingDecision:
        """Score mixed continuous rolling against per-grade splitting and return the ruling."""
        cfg = config or PackingAdjudicationConfig.default()
        if not items:
            raise MixedPackingValidationError("cannot adjudicate an empty coil plan")
        catalog = catalog or default_grade_catalog()
        ts_ms = int(now_ms or time.time() * 1000)

        ordered = sorted(items, key=lambda it: (int(it.order_hint), it.coil_id))
        groups: dict[str, list[CoilPackingItem]] = {}
        for item in ordered:
            groups.setdefault(item.packing_group_id, []).append(item)
        group_ids = list(groups.keys())
        grade_of = {gid: self._resolve_grade_code(gid, groups[gid], catalog) for gid in group_ids}
        target_of = {
            gid: self._resolve_target(gid, groups[gid], catalog) for gid in group_ids
        }

        total_length = sum(item.length_m for item in ordered)
        total_coils = len(ordered)

        sequential_transitions = sum(
            1 for a, b in zip(ordered, ordered[1:]) if a.packing_group_id != b.packing_group_id
        )
        blocked_transitions = max(0, len(group_ids) - 1)
        effective_transitions_mixed = (
            blocked_transitions if cfg.allow_reorder_into_blocks else sequential_transitions
        )

        fragment_groups = [
            gid
            for gid in group_ids
            if sum(it.length_m for it in groups[gid]) > 0
            and sum(it.length_m for it in groups[gid]) < cfg.min_batch_length_m
        ]

        targets = [t for t in target_of.values() if t and t > 0]
        target_spread = (max(targets) - min(targets)) if len(targets) >= 2 else 0.0
        spread_risk = _clamp01(target_spread / max(1.0, cfg.max_target_spread_gsm))
        transition_risk = _clamp01(effective_transitions_mixed * 0.25)
        raw_cross_risk = 0.6 * spread_risk + 0.4 * transition_risk
        mixed_risk = raw_cross_risk * (1.0 - _clamp01(cfg.isolation_risk_discount))

        mixed_violations: list[str] = []
        if target_spread > cfg.max_target_spread_gsm:
            mixed_violations.append(
                f"target_spread {target_spread:.1f} g/m2 exceeds gate {cfg.max_target_spread_gsm:.1f}"
            )
        if mixed_risk > cfg.max_cross_grade_risk:
            mixed_violations.append(
                f"residual cross-grade risk {mixed_risk:.3f} exceeds gate {cfg.max_cross_grade_risk:.3f}"
            )

        mixed_metrics = self._option_metrics(
            strategy=PackingStrategy.MIXED.value,
            label="混批连轧（packing_group_id 分组独立归约 + 按牌号成块 + 焊缝/空测/迟到掩码）",
            batch_count=1,
            group_count=len(group_ids),
            coil_count=total_coils,
            sequential_transitions=sequential_transitions,
            transitions=effective_transitions_mixed,
            fragment_count=0,
            total_length=total_length,
            cfg=cfg,
            risk=mixed_risk,
            violations=tuple(mixed_violations),
            extra={
                "raw_cross_grade_risk": round(raw_cross_risk, 6),
                "target_spread_gsm": round(target_spread, 3),
                "blocked_transitions": blocked_transitions,
                "reorder_applied": cfg.allow_reorder_into_blocks,
            },
        )
        split_metrics = self._option_metrics(
            strategy=PackingStrategy.SPLIT_BY_GRADE.value,
            label="逐牌拆开（每个锌层牌号独立整批，各自穿带与配方）",
            batch_count=len(group_ids),
            group_count=len(group_ids),
            coil_count=total_coils,
            sequential_transitions=0,
            transitions=0,
            fragment_count=len(fragment_groups),
            total_length=total_length,
            cfg=cfg,
            risk=0.0,
            violations=(),
            extra={
                "fragment_groups": list(fragment_groups),
                "grade_batch_lengths_m": {
                    gid: round(sum(it.length_m for it in groups[gid]), 3) for gid in group_ids
                },
            },
        )

        options = self._normalize_utilities([mixed_metrics, split_metrics], cfg)
        mixed_score, split_score = options[0], options[1]

        mixed_feasible = not mixed_violations
        ranked = sorted(
            options,
            key=lambda o: (
                o.utility_score,
                1 if o.strategy == cfg.tie_break_prefer else 0,
            ),
            reverse=True,
        )
        winner = ranked[0]
        if winner.strategy == PackingStrategy.MIXED.value and not mixed_feasible:
            winner = split_score
            selected_by = "hard_gate"
        else:
            selected_by = "utility"

        recommended_sequence = tuple(
            item.coil_id for gid in group_ids for item in groups[gid]
        )
        grade_blocks = tuple(
            {
                "packing_group_id": gid,
                "grade_code": grade_of[gid],
                "target_gsm": target_of[gid],
                "coil_ids": [it.coil_id for it in groups[gid]],
                "coil_count": len(groups[gid]),
                "length_m": round(sum(it.length_m for it in groups[gid]), 3),
            }
            for gid in group_ids
        )

        config_digest = hashlib.sha256(
            json.dumps(cfg.to_dict(), sort_keys=True, ensure_ascii=False).encode("utf-8")
        ).hexdigest()[:16]
        plan_fingerprint = hashlib.sha256(
            "|".join(
                f"{it.coil_id}:{it.packing_group_id}:{it.length_m:.3f}" for it in ordered
            ).encode("utf-8")
        ).hexdigest()[:12]
        decision_id = f"DEC-{plan_fingerprint}-{config_digest}"

        basis = self._build_basis(
            cfg=cfg,
            group_ids=group_ids,
            grade_of=grade_of,
            target_of=target_of,
            total_coils=total_coils,
            total_length=total_length,
            sequential_transitions=sequential_transitions,
            blocked_transitions=blocked_transitions,
            fragment_groups=fragment_groups,
            mixed=mixed_score,
            split=split_score,
            winner=winner,
            selected_by=selected_by,
            mixed_violations=mixed_violations,
            evidence=evidence,
        )

        evidence_dict: dict[str, Any] = {
            "grade_count": len(group_ids),
            "coil_count": total_coils,
            "total_length_m": round(total_length, 3),
            "grade_targets_gsm": {gid: target_of[gid] for gid in group_ids},
            "grade_codes": grade_of,
            "target_spread_gsm": round(target_spread, 3),
            "sequential_transition_count": sequential_transitions,
            "blocked_transition_count": blocked_transitions,
            "fragment_groups": fragment_groups,
            "isolation_enabled": True,
            "isolation_risk_discount": cfg.isolation_risk_discount,
            "hard_gates": {
                "max_target_spread_gsm": cfg.max_target_spread_gsm,
                "max_cross_grade_risk": cfg.max_cross_grade_risk,
                "budget_processing_ms": cfg.budget_processing_ms,
            },
            "utilities": {o.strategy: o.utility_score for o in options},
            "selected_by": selected_by,
        }
        if evidence:
            evidence_dict["verification"] = dict(evidence)

        return PackingDecision(
            decision_id=decision_id,
            selected_strategy=winner.strategy,
            selected_label=winner.label,
            feasible=winner.feasible,
            options=tuple(options),
            basis=tuple(basis),
            evidence=evidence_dict,
            recommended_sequence=recommended_sequence,
            grade_blocks=grade_blocks,
            config_digest=config_digest,
            created_ts_ms=ts_ms,
        )

    # ------------------------------------------------------------------ helpers

    @staticmethod
    def _resolve_grade_code(
        group_id: str,
        group_items: Sequence[CoilPackingItem],
        catalog: Mapping[str, GradeProfile],
    ) -> str:
        profile = catalog.get(group_id)
        if profile is not None:
            return profile.grade_code
        for item in group_items:
            if item.grade_code:
                return item.grade_code
        match = re.search(r"(\d{2,4})", group_id)
        return f"Z{int(match.group(1))}" if match else group_id

    @classmethod
    def _resolve_target(
        cls,
        group_id: str,
        group_items: Sequence[CoilPackingItem],
        catalog: Mapping[str, GradeProfile],
    ) -> float:
        profile = catalog.get(group_id)
        if profile is not None:
            return float(profile.target_gsm)
        for item in group_items:
            if item.target_gsm is not None:
                return float(item.target_gsm)
        for profile in catalog.values():
            if profile.grade_code.upper() == group_id.upper():
                return float(profile.target_gsm)
        return 0.0

    @staticmethod
    def _option_metrics(
        *,
        strategy: str,
        label: str,
        batch_count: int,
        group_count: int,
        coil_count: int,
        sequential_transitions: int,
        transitions: int,
        fragment_count: int,
        total_length: float,
        cfg: PackingAdjudicationConfig,
        risk: float,
        violations: tuple[str, ...],
        extra: Mapping[str, Any],
    ) -> PackingOptionScore:
        run_duration = (total_length / cfg.line_speed_mpm) * 60_000.0 if total_length > 0 else 0.0
        setup_cost = batch_count * cfg.setup_overhead_ms_per_batch
        transition_cost = transitions * cfg.transition_stabilize_ms
        fragment_cost = fragment_count * cfg.fragment_batch_cost_ms
        total_estimated = run_duration + setup_cost + transition_cost + fragment_cost
        hours = total_estimated / 3_600_000.0 if total_estimated > 0 else 0.0
        coils_per_hour = coil_count / hours if hours > 0 else 0.0
        return PackingOptionScore(
            strategy=strategy,
            label=label,
            feasible=not violations,
            batch_count=batch_count,
            grade_group_count=group_count,
            sequential_transition_count=sequential_transitions,
            cross_grade_transition_count=transitions,
            fragment_batch_count=fragment_count,
            total_length_m=total_length,
            run_duration_ms=run_duration,
            setup_cost_ms=setup_cost,
            transition_cost_ms=transition_cost,
            fragment_cost_ms=fragment_cost,
            total_estimated_ms=total_estimated,
            estimated_coils_per_hour=coils_per_hour,
            cross_grade_risk_score=risk,
            throughput_score=0.0,
            batch_economy_score=0.0,
            risk_utility_score=1.0 - risk,
            utility_score=0.0,
            constraint_violations=violations,
            metrics=dict(extra),
        )

    @staticmethod
    def _normalize_utilities(
        options: Sequence[PackingOptionScore], cfg: PackingAdjudicationConfig
    ) -> list[PackingOptionScore]:
        """Fill min-max normalized throughput/economy scores and the weighted utility."""
        totals = [o.total_estimated_ms for o in options]
        non_run_costs = [
            o.setup_cost_ms + o.transition_cost_ms + o.fragment_cost_ms for o in options
        ]
        t_min, t_max = min(totals), max(totals)
        c_min, c_max = min(non_run_costs), max(non_run_costs)

        def _inverse_norm(value: float, lo: float, hi: float) -> float:
            if hi <= lo:
                return 1.0
            return _clamp01(1.0 - (value - lo) / (hi - lo))

        normalized: list[PackingOptionScore] = []
        for o in options:
            tp = _inverse_norm(o.total_estimated_ms, t_min, t_max)
            eco = _inverse_norm(
                o.setup_cost_ms + o.transition_cost_ms + o.fragment_cost_ms, c_min, c_max
            )
            utility = (
                cfg.throughput_weight * tp
                + cfg.batch_economy_weight * eco
                + cfg.risk_weight * o.risk_utility_score
            )
            normalized.append(
                PackingOptionScore(
                    strategy=o.strategy,
                    label=o.label,
                    feasible=o.feasible,
                    batch_count=o.batch_count,
                    grade_group_count=o.grade_group_count,
                    sequential_transition_count=o.sequential_transition_count,
                    cross_grade_transition_count=o.cross_grade_transition_count,
                    fragment_batch_count=o.fragment_batch_count,
                    total_length_m=o.total_length_m,
                    run_duration_ms=o.run_duration_ms,
                    setup_cost_ms=o.setup_cost_ms,
                    transition_cost_ms=o.transition_cost_ms,
                    fragment_cost_ms=o.fragment_cost_ms,
                    total_estimated_ms=o.total_estimated_ms,
                    estimated_coils_per_hour=o.estimated_coils_per_hour,
                    cross_grade_risk_score=o.cross_grade_risk_score,
                    throughput_score=tp,
                    batch_economy_score=eco,
                    risk_utility_score=o.risk_utility_score,
                    utility_score=utility,
                    constraint_violations=o.constraint_violations,
                    metrics=dict(o.metrics),
                )
            )
        return normalized

    @staticmethod
    def _build_basis(
        *,
        cfg: PackingAdjudicationConfig,
        group_ids: Sequence[str],
        grade_of: Mapping[str, str],
        target_of: Mapping[str, float],
        total_coils: int,
        total_length: float,
        sequential_transitions: int,
        blocked_transitions: int,
        fragment_groups: Sequence[str],
        mixed: PackingOptionScore,
        split: PackingOptionScore,
        winner: PackingOptionScore,
        selected_by: str,
        mixed_violations: Sequence[str],
        evidence: Mapping[str, Any] | None,
    ) -> list[str]:
        lines: list[str] = []
        grade_desc = "、".join(
            f"{grade_of[gid]}({target_of[gid]:g}g/m²)" if target_of[gid] else grade_of[gid]
            for gid in group_ids
        )
        lines.append(
            f"计划共 {total_coils} 卷、{len(group_ids)} 个锌层牌号组：{grade_desc}；"
            f"总长度 {total_length:.0f} m，目标克重跨度见证据。"
        )
        lines.append(
            f"上线形态：原始焊连顺序存在 {sequential_transitions} 次跨牌号焊缝；"
            f"按牌号成块重排后仅需 {blocked_transitions} 次块间换牌焊缝，"
            f"每次换牌预留 {cfg.transition_stabilize_ms / 1000:.0f} s 稳定时间。"
        )
        if fragment_groups:
            # Fragment detail with lengths (grade batch lengths are recorded on the split option).
            grade_lengths = split.metrics.get("grade_batch_lengths_m", {})
            frag_parts = []
            for gid in fragment_groups:
                length = grade_lengths.get(gid)
                frag_parts.append(
                    f"{grade_of.get(gid, gid)} 组长度 {length:g} m < 最小整批 {cfg.min_batch_length_m:g} m"
                    if length is not None
                    else f"{grade_of.get(gid, gid)} 低于最小整批 {cfg.min_batch_length_m:g} m"
                )
            lines.append("逐牌拆开时 " + "；".join(frag_parts) + "，将形成碎批并产生碎批成本。")
        else:
            lines.append(f"各牌号独立长度均达到 {cfg.min_batch_length_m:g} m 最小整批门槛，拆牌不会产生碎批。")

        lines.append(
            f"混批方案：1 个连轧批、穿带 {mixed.batch_count} 次、跨牌过渡 {mixed.cross_grade_transition_count} 次、"
            f"碎批 {mixed.fragment_batch_count} 个；估算占用 {mixed.total_estimated_ms / 1000:.0f} s，"
            f"残余串牌号风险 {mixed.cross_grade_risk_score:.3f}（隔离折扣后）。"
        )
        lines.append(
            f"拆牌方案：{split.batch_count} 个独立整批、穿带 {split.batch_count} 次、"
            f"碎批 {split.fragment_batch_count} 个；估算占用 {split.total_estimated_ms / 1000:.0f} s，"
            f"跨牌风险 0。"
        )
        lines.append(
            f"加权效用（吞吐权重 {cfg.throughput_weight:.2f}/批经济 {cfg.batch_economy_weight:.2f}/风险 {cfg.risk_weight:.2f}）："
            f"混批 {mixed.utility_score:.4f} vs 拆牌 {split.utility_score:.4f}。"
        )
        if mixed_violations:
            lines.append("混批未过硬性闸门：" + "；".join(mixed_violations) + "，按规则改判拆牌。")
        if evidence:
            if evidence.get("parity_passed"):
                lines.append(
                    f"已核验：混批各组与各牌号独立整批五态最大误差 "
                    f"{evidence.get('parity_max_delta', 0.0):.2e} ≤ 1e-12，组间零串扰；"
                    f"焊缝/空测/迟到读数零贡献（最大漂移 {evidence.get('zero_contribution_max_delta', 0.0):.2e}）。"
                )
            if evidence.get("restart_reconcile_reproduced"):
                lines.append("乱序并发提交与断电重启后 SQLite WAL 对账摘要可复现，数值偏差 ≤ 1e-12。")
            if evidence.get("within_budget") is not None:
                lines.append(
                    f"连轧归约耗时 {evidence.get('elapsed_ms', 0.0):.2f} ms ≤ 预算 "
                    f"{evidence.get('budget_ms', cfg.budget_processing_ms):.0f} ms；流式状态 O(牌号×区段) 不膨胀。"
                )
        if selected_by == "hard_gate":
            lines.append(f"裁定：{winner.strategy}（硬性闸门优先于效用评分）。")
        else:
            reason = "效用更高且全部硬性闸门通过" if winner.strategy == PackingStrategy.MIXED.value else "效用更高"
            lines.append(f"裁定：{winner.strategy}（{reason}，decision_id 见证据摘要）。")
        return lines


class MixedPackingService:
    """Group-isolated mixed pack reduction, WAL checkpointing, reconciliation, and acceptance harness."""

    def __init__(
        self,
        store: GalvPolicyStore | None = None,
        intake: StripCoilIntakeService | None = None,
        aggregator: AirKnifeShardAggregator | None = None,
    ) -> None:
        self._store = store or GalvPolicyStore(":memory:")
        self._owns_store = store is None
        self._intake = intake or StripCoilIntakeService()
        self._agg = aggregator or AirKnifeShardAggregator()
        self._adjudicator = PackingAdjudicator()
        self._pack_group_batches: dict[str, dict[str, ShardAggregateBatch]] = {}

    @property
    def store(self) -> GalvPolicyStore:
        return self._store

    def close(self) -> None:
        if self._owns_store:
            self._store.close()

    # ------------------------------------------------------------- catalogs

    @staticmethod
    def default_catalog() -> dict[str, GradeProfile]:
        return default_grade_catalog()

    @staticmethod
    def build_catalog(profiles: Sequence[GradeProfile | dict[str, Any]] | None) -> dict[str, GradeProfile]:
        """Merge the built-in Z80/Z120/Z275 catalog with caller-supplied grade profiles."""
        catalog = default_grade_catalog()
        for raw in profiles or ():
            profile = raw if isinstance(raw, GradeProfile) else GradeProfile.from_dict(raw)
            catalog[profile.packing_group_id] = profile
            catalog[profile.grade_code] = profile
        return catalog

    @staticmethod
    def _grade_code_norm(group_id: str) -> str:
        match = re.search(r"(\d{2,4})", str(group_id))
        return f"Z{int(match.group(1))}" if match else str(group_id).strip().upper()

    def resolve_profile(
        self,
        group_id: str,
        catalog: Mapping[str, GradeProfile] | None,
        frames: Sequence[CoilGaugeFrame] | None = None,
    ) -> GradeProfile | None:
        if catalog:
            if group_id in catalog:
                return catalog[group_id]
            wanted = self._grade_code_norm(group_id)
            for profile in catalog.values():
                if (
                    profile.packing_group_id == group_id
                    or profile.grade_code.upper() == wanted
                    or profile.packing_group_id.upper() == str(group_id).strip().upper()
                ):
                    return profile
        if frames:
            values = [f.coating_gsm for f in frames if math.isfinite(f.coating_gsm)]
            target = sum(values) / len(values) if values else 120.0
            return GradeProfile(
                packing_group_id=group_id,
                grade_code=self._grade_code_norm(group_id),
                target_gsm=target,
                gap_nominal_mm=1.15,
            )
        return None

    def adjudicate(
        self,
        items: Sequence[CoilPackingItem | dict[str, Any]],
        config: PackingAdjudicationConfig | dict[str, Any] | None = None,
        catalog: Mapping[str, GradeProfile] | None = None,
        evidence: Mapping[str, Any] | None = None,
    ) -> PackingDecision:
        normalized = [
            item if isinstance(item, CoilPackingItem) else CoilPackingItem.from_dict(item)
            for item in items
        ]
        cfg = (
            config
            if isinstance(config, PackingAdjudicationConfig)
            else PackingAdjudicationConfig.from_dict(config)
        )
        return self._adjudicator.adjudicate(normalized, cfg, catalog or self.default_catalog(), evidence)

    # ------------------------------------------------------------- scenario

    @staticmethod
    def generate_mixed_grade_scenario(
        *,
        coils_per_grade: int = 4,
        zones_per_coil: int = 6,
        frames_per_zone: int = 4,
        base_ts_ms: int = 1_700_000_000_000,
        include_decoys: bool = True,
    ) -> MixedGradeScenario:
        """Build a deterministic Z80/Z120/Z275 welded mixed strip with seam/empty/late decoys."""
        coils_per_grade = max(1, int(coils_per_grade))
        zones_per_coil = max(1, int(zones_per_coil))
        frames_per_zone = max(1, int(frames_per_zone))
        profiles = default_grade_catalog()
        pattern = ("Z275", "Z80", "Z120", "Z120", "Z80", "Z275", "Z80", "Z120", "Z275", "Z120", "Z80", "Z275")
        sequence = [pattern[i % len(pattern)] for i in range(3 * coils_per_grade)]

        normal_frames: list[CoilGaugeFrame] = []
        items: list[CoilPackingItem] = []
        coil_grade: dict[str, str] = {}
        seen: dict[str, int] = {}

        for idx, gid in enumerate(sequence):
            profile = profiles[gid]
            seen[gid] = seen.get(gid, 0) + 1
            coil_id = f"MIX-{idx + 1:04d}-{gid}"
            coil_grade[coil_id] = gid
            if gid == "Z80":
                length_m = 160.0 + (seen[gid] % 4) * 15.0
            elif gid == "Z120":
                length_m = 380.0 + (seen[gid] % 4) * 25.0
            else:
                length_m = 430.0 + (seen[gid] % 4) * 30.0
            items.append(
                CoilPackingItem(
                    coil_id=coil_id,
                    packing_group_id=gid,
                    grade_code=gid,
                    target_gsm=profile.target_gsm,
                    length_m=round(length_m, 3),
                    frame_count=zones_per_coil * frames_per_zone,
                    order_hint=idx,
                )
            )
            coil_bias = ((idx * 7) % 11 - 5) * 0.35
            for z_idx in range(zones_per_coil):
                is_edge = z_idx in (0, zones_per_coil - 1)
                zone_profile = 1.6 if is_edge else -0.3 * ((z_idx % 3) - 1)
                for step in range(frames_per_zone):
                    ts_ms = base_ts_ms + idx * 2000 + step * 120 + z_idx * 13
                    wave = math.sin((idx + 1) * 0.7 + z_idx * 0.9 + step * 0.4) * 1.0
                    dross_spike = 5.5 if (is_edge and step == frames_per_zone - 1) else 0.0
                    coating = profile.target_gsm + coil_bias + zone_profile + wave + dross_spike
                    pressure = profile.pressure_nominal_kpa + 0.5 * zone_profile - 0.1 * wave + (1.2 if is_edge else 0.0)
                    speed = 135.0 + ((idx + step) % 5) * 2.0
                    gap = profile.gap_nominal_mm + (0.03 if is_edge else -0.008) + 0.004 * step
                    logit = -2.0 + 0.3 * abs(wave) + (0.5 if is_edge else 0.0) + (4.0 if dross_spike else 0.0)
                    normal_frames.append(
                        CoilGaugeFrame(
                            coil_id=coil_id,
                            zone_idx=z_idx,
                            ts_ms=ts_ms,
                            coating_gsm=round(coating, 6),
                            air_pressure_kpa=round(pressure, 6),
                            strip_speed_mpm=round(speed, 4),
                            lip_gap_mm=round(gap, 6),
                            dross_logit=round(logit, 6),
                            packing_group_id=gid,
                        )
                    )

        watermark_ms = max(f.ts_ms for f in normal_frames) + 200
        all_frames = list(normal_frames)

        if include_decoys:
            # Weld-seam sweep frames at every coil leading boundary (extreme dummy readings).
            for idx, gid in enumerate(sequence):
                coil_id = f"MIX-{idx + 1:04d}-{gid}"
                boundary_ts = base_ts_ms + idx * 2000 - 24
                for z_idx in range(min(zones_per_coil, 4)):
                    all_frames.append(
                        CoilGaugeFrame(
                            coil_id=coil_id,
                            zone_idx=z_idx,
                            ts_ms=boundary_ts - z_idx * 7,
                            coating_gsm=9000.0 + z_idx * 137.0 + idx,
                            air_pressure_kpa=9999.0,
                            strip_speed_mpm=140.0,
                            lip_gap_mm=8.0,
                            dross_logit=700.0,
                            is_weld_seam=True,
                            mask_valid=False,
                            packing_group_id=gid,
                            shard_id="weld-decoy",
                        )
                    )
            # Empty XRF measurements (aperture sees no strip); keep inside the causal window.
            for i in range(3):
                gid = ("Z80", "Z120", "Z275")[i % 3]
                all_frames.append(
                    CoilGaugeFrame(
                        coil_id=f"EMPTY-MEAS-{i:03d}",
                        zone_idx=i % zones_per_coil,
                        ts_ms=watermark_ms - 1_000 + i * 40,
                        coating_gsm=-999.0,
                        air_pressure_kpa=0.0,
                        strip_speed_mpm=0.0,
                        lip_gap_mm=0.0,
                        is_empty_measurement=True,
                        packing_group_id=gid,
                        shard_id="empty-decoy",
                    )
                )
            # Explicitly flagged late readings still inside the timestamp window.
            for i in range(2):
                gid = ("Z120", "Z275")[i % 2]
                all_frames.append(
                    CoilGaugeFrame(
                        coil_id=f"LATE-FLAG-{i:03d}",
                        zone_idx=(i + 1) % zones_per_coil,
                        ts_ms=watermark_ms - 600 + i * 20,
                        coating_gsm=1.0e8 + i * 1000.0,
                        air_pressure_kpa=999.0,
                        strip_speed_mpm=140.0,
                        lip_gap_mm=8.0,
                        is_late_reading=True,
                        packing_group_id=gid,
                        shard_id="late-decoy",
                    )
                )
            # Readings beyond the causal watermark (late window-crossing arrivals).
            for i in range(4):
                gid = ("Z80", "Z120", "Z275", "Z120")[i]
                all_frames.append(
                    CoilGaugeFrame(
                        coil_id=f"LATE-WM-{i:03d}",
                        zone_idx=i % zones_per_coil,
                        ts_ms=watermark_ms + 100 + i * 100,
                        coating_gsm=1.0e8 + i * 10_000.0,
                        air_pressure_kpa=999.0,
                        strip_speed_mpm=140.0,
                        lip_gap_mm=8.0,
                        packing_group_id=gid,
                        shard_id="future-decoy",
                    )
                )

        return MixedGradeScenario(
            frames=tuple(all_frames),
            items=tuple(items),
            profiles=tuple(profiles[g] for g in ("Z80", "Z120", "Z275")),
            watermark_ms=watermark_ms,
            coil_grade=coil_grade,
        )

    # ------------------------------------------------------------- reduction

    @staticmethod
    def _compare_batches(
        baseline: ShardAggregateBatch, candidate: ShardAggregateBatch
    ) -> tuple[float, float]:
        if set(baseline.zone_states.keys()) != set(candidate.zone_states.keys()):
            return float("inf"), float("inf")
        max_mean_d = 0.0
        max_var_d = 0.0
        for z_idx, base_acc in baseline.zone_states.items():
            cand_acc = candidate.zone_states[z_idx]
            if base_acc.count != cand_acc.count:
                return float("inf"), float("inf")
            max_mean_d = max(max_mean_d, abs(base_acc.mean_gsm - cand_acc.mean_gsm))
            max_var_d = max(max_var_d, abs(base_acc.variance_gsm - cand_acc.variance_gsm))
        return max_mean_d, max_var_d

    @staticmethod
    def _compare_param_offsets(expected: Any, actual: Any) -> float:
        exp_offsets = expected.zone_offsets
        act_offsets = actual.zone_offsets
        if set(exp_offsets.keys()) != set(act_offsets.keys()):
            return float("inf")
        max_d = 0.0
        for z_idx, e_off in exp_offsets.items():
            a_off = act_offsets[z_idx]
            max_d = max(
                max_d,
                abs(e_off.pressure_offset_kpa - a_off.pressure_offset_kpa),
                abs(e_off.gap_offset_mm - a_off.gap_offset_mm),
            )
        return max_d

    @staticmethod
    def _combined_digest(group_batches: Mapping[str, ShardAggregateBatch]) -> str:
        hasher = hashlib.sha256()
        hasher.update("mixed-pack-v1;".encode("utf-8"))
        for gid in sorted(group_batches.keys()):
            batch = group_batches[gid]
            hasher.update(
                f"group={gid};pv={batch.policy_version};n={batch.total_active_count};".encode("utf-8")
            )
            for z_idx, acc in sorted(batch.zone_states.items()):
                hasher.update(
                    f"{z_idx}:{acc.count}:{acc.mean_gsm:.11f}:{acc.variance_gsm:.11f}:"
                    f"{acc.mean_pressure_kpa:.11f}:{acc.mean_gap_residual_mm:.11f}|".encode("utf-8")
                )
        return hasher.hexdigest()[:24]

    def _group_batches(
        self,
        frames: Sequence[CoilGaugeFrame],
        watermark_ms: int,
        catalog: Mapping[str, GradeProfile] | None,
        policy_version: int,
    ) -> dict[str, ShardAggregateBatch]:
        intake_res = self._intake.ingest_frames(frames, IntakeConfig(watermark_ms=int(watermark_ms)))
        grouped: dict[str, list[CoilGaugeFrame]] = {}
        for frame in intake_res.canonical_frames:
            grouped.setdefault(frame.packing_group_id, []).append(frame)
        batches: dict[str, ShardAggregateBatch] = {}
        for gid, group_frames in grouped.items():
            profile = self.resolve_profile(gid, catalog, group_frames)
            gap_nominal = profile.gap_nominal_mm if profile is not None else 1.15
            batches[gid] = self._agg.reduce_frames(
                group_frames,
                shard_id=f"group-batch-{gid}",
                policy_version=policy_version,
                gap_nominal_mm=gap_nominal,
            )
        return batches

    def _run_grade_step(
        self,
        batches: Sequence[ShardAggregateBatch],
        policy: GalvPolicyVersion,
    ) -> Any:
        stepper = CoatingParamStepper(policy_version=policy.version)
        for batch in batches:
            stepper.accumulate_shard(batch, policy)
        return stepper.commit_step(policy)

    def _zero_contribution_checks(
        self,
        clean_frames: Sequence[CoilGaugeFrame],
        watermark_ms: int,
        catalog: Mapping[str, GradeProfile] | None,
        policy_version: int,
    ) -> dict[str, dict[str, Any]]:
        """Inject extreme decoy frames of every mask class and prove group stats stay identical."""
        clean_batches = self._group_batches(clean_frames, watermark_ms, catalog, policy_version)
        wm = int(watermark_ms)

        def _frame(i: int, **overrides: Any) -> CoilGaugeFrame:
            base = dict(
                coil_id=f"ZC-{overrides.pop('kind', 'X')}-{i:03d}",
                zone_idx=i % 6,
                ts_ms=wm - 500 - i,
                coating_gsm=9.5e6 + i * 111.0,
                air_pressure_kpa=9999.0,
                strip_speed_mpm=140.0,
                lip_gap_mm=8.0,
                dross_logit=700.0,
                packing_group_id="Z275",
            )
            base.update(overrides)
            return CoilGaugeFrame(**base)

        specs: dict[str, list[CoilGaugeFrame]] = {
            FrameRejectReason.WELD_SEAM.value: [
                _frame(i, kind="WELD", is_weld_seam=True, mask_valid=False) for i in range(6)
            ],
            FrameRejectReason.EMPTY_MEASUREMENT.value: [
                _frame(i, kind="EMPTY", coating_gsm=-999.0, air_pressure_kpa=0.0,
                       strip_speed_mpm=0.0, lip_gap_mm=0.0, is_empty_measurement=True)
                for i in range(4)
            ],
            FrameRejectReason.LATE_READING.value: [
                _frame(i, kind="LATE", is_late_reading=True) for i in range(4)
            ],
            FrameRejectReason.FUTURE_WATERMARK.value: [
                _frame(i, kind="FUTURE", ts_ms=wm + 100 + i * 50) for i in range(4)
            ],
            FrameRejectReason.PADDING_SLOT.value: [
                _frame(i, kind="PAD", is_padding=True) for i in range(6)
            ],
            FrameRejectReason.EXPLICIT_MASK.value: [
                _frame(i, kind="MASK", mask_valid=False) for i in range(4)
            ],
            FrameRejectReason.SENTINEL_MISSING.value: [
                _frame(i, kind="SENT", coating_gsm=-9999.0) for i in range(3)
            ],
        }

        results: dict[str, dict[str, Any]] = {}
        for reason, decoys in specs.items():
            augmented = list(clean_frames) + decoys
            aug_batches = self._group_batches(augmented, wm, catalog, policy_version)
            max_delta = 0.0
            digest_unchanged = set(clean_batches.keys()) == set(aug_batches.keys())
            for gid, clean_batch in clean_batches.items():
                aug_batch = aug_batches.get(gid)
                if aug_batch is None:
                    digest_unchanged = False
                    continue
                mean_d, var_d = self._compare_batches(clean_batch, aug_batch)
                max_delta = max(max_delta, mean_d, var_d)
                if clean_batch.digest != aug_batch.digest:
                    digest_unchanged = False
            results[reason] = {
                "verified": max_delta <= 1e-12 and digest_unchanged,
                "max_delta": max_delta,
                "digest_unchanged": digest_unchanged,
                "injected_count": len(decoys),
            }
        return results

    def reduce_mixed_pack(
        self,
        pack_id: str,
        frames: Sequence[CoilGaugeFrame],
        watermark_ms: int,
        *,
        catalog: Mapping[str, GradeProfile] | None = None,
        policy_version: int = 1,
        budget_ms: float = 1000.0,
        strategy: str = PackingStrategy.MIXED.value,
        run_param_steps: bool = True,
        check_zero_contribution: bool = True,
    ) -> MixedPackingReport:
        """Reduce a mixed welded pack into independent per-grade groups with parity evidence."""
        started = time.perf_counter()
        catalog = catalog or self.default_catalog()
        wm = int(watermark_ms)
        strategy = normalize_strategy(strategy)

        intake_res = self._intake.ingest_frames(frames, IntakeConfig(watermark_ms=wm))
        reject_counts: dict[str, int] = {}
        for record in intake_res.records:
            if not record.active and record.reject_reason is not None:
                key = record.reject_reason.value
                reject_counts[key] = reject_counts.get(key, 0) + 1

        grouped_active: dict[str, list[CoilGaugeFrame]] = {}
        for frame in intake_res.canonical_frames:
            grouped_active.setdefault(frame.packing_group_id, []).append(frame)

        zero_results: dict[str, dict[str, Any]] = {}
        if check_zero_contribution and intake_res.canonical_frames:
            zero_results = self._zero_contribution_checks(
                intake_res.canonical_frames, wm, catalog, policy_version
            )
        zc_max = max((r["max_delta"] for r in zero_results.values()), default=0.0)
        zc_all_verified = all(r["verified"] for r in zero_results.values()) if zero_results else True

        group_results: dict[str, GroupPackingResult] = {}
        for gid in sorted(grouped_active.keys()):
            group_frames = grouped_active[gid]
            profile = self.resolve_profile(gid, catalog, group_frames)
            gap_nominal = profile.gap_nominal_mm if profile is not None else 1.15
            target_gsm = float(profile.target_gsm) if profile is not None else (
                sum(f.coating_gsm for f in group_frames) / len(group_frames)
            )

            mixed_batch = self._agg.reduce_frames(
                group_frames,
                shard_id=f"{pack_id}:{gid}",
                policy_version=policy_version,
                gap_nominal_mm=gap_nominal,
            )

            raw_group = [f for f in frames if f.packing_group_id == gid]
            independent_in = self._intake.ingest_frames(raw_group, IntakeConfig(watermark_ms=wm))
            independent_batch = self._agg.reduce_frames(
                independent_in.canonical_frames,
                shard_id=f"independent-{pack_id}-{gid}",
                policy_version=policy_version,
                gap_nominal_mm=gap_nominal,
            )
            mean_d, var_d = self._compare_batches(independent_batch, mixed_batch)

            grade_policy = (
                profile.to_policy(version=policy_version, created_ts_ms=wm)
                if profile is not None
                else GalvPolicyVersion(
                    version=policy_version,
                    policy_name=f"grade-{gid}-fallback",
                    target_gsm=target_gsm,
                    baseline_offset_gsm=target_gsm,
                    pressure_nominal_kpa=34.0,
                    gap_nominal_mm=gap_nominal,
                    dross_z_threshold=2.75,
                    step_lr=0.08,
                    grad_clip=0.45,
                    decay_factor=0.92,
                    created_ts_ms=wm,
                    is_active=False,
                )
            )

            param_max_d = 0.0
            grade_offsets: dict[str, dict[str, Any]] = {}
            independent_offsets: dict[str, dict[str, Any]] = {}
            if run_param_steps:
                grade_step = self._run_grade_step([mixed_batch], grade_policy)
                ind_step = self._run_grade_step([independent_batch], grade_policy)
                param_max_d = self._compare_param_offsets(ind_step, grade_step)
                grade_offsets = {str(z): off.to_dict() for z, off in sorted(grade_step.zone_offsets.items())}
                independent_offsets = {
                    str(z): off.to_dict() for z, off in sorted(ind_step.zone_offsets.items())
                }

            parity_passed = (
                mixed_batch.total_active_count == independent_batch.total_active_count
                and mean_d <= 1e-12
                and var_d <= 1e-12
                and param_max_d <= 1e-12
            )
            group_results[gid] = GroupPackingResult(
                packing_group_id=gid,
                grade_code=(profile.grade_code if profile is not None else self._grade_code_norm(gid)),
                target_gsm=target_gsm,
                active_count=mixed_batch.total_active_count,
                mixed_digest=mixed_batch.digest,
                independent_digest=independent_batch.digest,
                max_mean_delta=mean_d,
                max_variance_delta=var_d,
                max_param_delta=param_max_d,
                parity_passed=parity_passed,
                mixed_batch=mixed_batch,
                independent_batch=independent_batch,
                grade_param_offsets=grade_offsets,
                independent_param_offsets=independent_offsets,
                zero_contribution_verified=zc_all_verified,
                zero_contribution_max_delta=zc_max,
            )

        elapsed_ms = (time.perf_counter() - started) * 1000.0
        digest = self._combined_digest(
            {gid: g.mixed_batch for gid, g in group_results.items()}
        )
        return MixedPackingReport(
            pack_id=pack_id,
            watermark_ms=wm,
            strategy=strategy,
            group_count=len(group_results),
            total_active_count=sum(g.active_count for g in group_results.values()),
            groups=group_results,
            reject_counts=reject_counts,
            zero_contribution=zero_results,
            elapsed_ms=elapsed_ms,
            budget_ms=float(budget_ms),
            within_budget=elapsed_ms <= float(budget_ms),
            digest=digest,
        )

    def verify_grouped_five_regime(
        self,
        frames: Sequence[CoilGaugeFrame],
        watermark_ms: int,
        catalog: Mapping[str, GradeProfile] | None = None,
        *,
        micro_batch_size: int = 7,
        num_shards: int = 4,
        pad_count: int = 10,
        seed: int = 202611,
        tolerance: float = 1e-12,
    ) -> tuple[tuple[dict[str, Any], ...], float]:
        """Run single/micro/shuffled/multi-shard/padded regimes per grade vs its full batch."""
        catalog = catalog or self.default_catalog()
        cfg = IntakeConfig(watermark_ms=int(watermark_ms))
        by_group: dict[str, list[CoilGaugeFrame]] = {}
        for frame in frames:
            by_group.setdefault(frame.packing_group_id, []).append(frame)

        group_reports: list[dict[str, Any]] = []
        overall_max = 0.0
        for gid in sorted(by_group.keys()):
            group_frames = by_group[gid]
            profile = self.resolve_profile(gid, catalog, group_frames)
            gap_nominal = profile.gap_nominal_mm if profile is not None else 1.15
            policy = (
                profile.to_policy(version=1, created_ts_ms=int(watermark_ms))
                if profile is not None
                else GalvPolicyVersion(
                    1, f"grade-{gid}", 120.0, 120.0, 34.0, gap_nominal, 2.75,
                    0.08, 0.45, 0.92, int(watermark_ms), False,
                )
            )
            base_in = self._intake.ingest_frames(group_frames, cfg)
            base = self._agg.reduce_frames(
                base_in.canonical_frames, f"base-{gid}", 1, gap_nominal
            )
            base_step = self._run_grade_step([base], policy)
            regimes: list[dict[str, Any]] = []

            def _record(name: str, candidate: ShardAggregateBatch, cand_step: Any) -> None:
                mean_d, var_d = self._compare_batches(base, candidate)
                param_d = self._compare_param_offsets(base_step, cand_step)
                delta = max(mean_d, var_d, param_d)
                regimes.append(
                    {
                        "regime": name,
                        "active_count": candidate.total_active_count,
                        "max_mean_delta": mean_d,
                        "max_variance_delta": var_d,
                        "max_param_delta": param_d,
                        "max_delta": delta,
                        "passed": delta <= tolerance,
                    }
                )

            if base_in.canonical_frames:
                singles = [
                    self._agg.reduce_frames([f], f"single-{i}", 1, gap_nominal)
                    for i, f in enumerate(base_in.canonical_frames)
                ]
                single_m = self._agg.merge_batches(singles, "single-merged", 1)
                _record("single_record", single_m, self._run_grade_step(singles, policy))

                step_sz = max(1, micro_batch_size)
                micros = [
                    self._agg.reduce_frames(
                        base_in.canonical_frames[i : i + step_sz], f"micro-{i}", 1, gap_nominal
                    )
                    for i in range(0, len(base_in.canonical_frames), step_sz)
                ]
                micro_m = self._agg.merge_batches(micros, "micro-merged", 1)
                _record("micro_batch", micro_m, self._run_grade_step(micros, policy))

            shuffled = list(group_frames)
            random.Random(seed + hash(gid) % 1000).shuffle(shuffled)
            shuf_in = self._intake.ingest_frames(shuffled, cfg)
            shuf_b = self._agg.reduce_frames(shuf_in.canonical_frames, "shuffled", 1, gap_nominal)
            _record("shuffled_order", shuf_b, self._run_grade_step([shuf_b], policy))

            buckets = self._intake.partition_by_shard(group_frames, max(2, num_shards))
            shard_batches = [
                self._agg.reduce_frames(
                    self._intake.ingest_frames(bucket, cfg).canonical_frames,
                    f"shard-{i}", 1, gap_nominal,
                )
                for i, bucket in enumerate(buckets)
            ]
            shard_m = self._agg.merge_batches(shard_batches, "multi-shard", 1)
            _record("multi_shard", shard_m, self._run_grade_step(shard_batches, policy))

            padded = self._intake.inject_padding_slots(group_frames, pad_count, int(watermark_ms))
            pad_in = self._intake.ingest_frames(padded, cfg)
            pad_b = self._agg.reduce_frames(pad_in.canonical_frames, "padded", 1, gap_nominal)
            _record("padded_masked", pad_b, self._run_grade_step([pad_b], policy))

            group_max = max(r["max_delta"] for r in regimes)
            overall_max = max(overall_max, group_max)
            group_reports.append(
                {
                    "packing_group_id": gid,
                    "grade_code": profile.grade_code if profile else gid,
                    "max_delta": group_max,
                    "passed": all(r["passed"] for r in regimes),
                    "regimes": regimes,
                }
            )
        return tuple(group_reports), overall_max

    # ------------------------------------------------------------- persistence

    def commit_report(
        self,
        report: MixedPackingReport,
        decision: PackingDecision | None = None,
    ) -> Any:
        """Persist a mixed pack's full per-group accumulator state with idempotency key."""
        groups_payload: dict[str, Any] = {}
        policy_version = 1
        for gid, group in report.groups.items():
            policy_version = group.mixed_batch.policy_version
            groups_payload[gid] = {
                "grade_code": group.grade_code,
                "target_gsm": group.target_gsm,
                "policy_version": group.mixed_batch.policy_version,
                "digest": group.mixed_digest,
                "zones": {
                    str(z_idx): acc.to_state_dict()
                    for z_idx, acc in sorted(group.mixed_batch.zone_states.items())
                },
            }
        payload = {
            "pack_id": report.pack_id,
            "watermark_ms": report.watermark_ms,
            "digest": report.digest,
            "groups": groups_payload,
        }
        active_decision = decision or report.decision
        commit = MixedPackCommit(
            pack_id=report.pack_id,
            strategy=active_decision.selected_strategy if active_decision else report.strategy,
            policy_version=policy_version,
            watermark_ms=report.watermark_ms,
            group_count=report.group_count,
            active_count=report.total_active_count,
            digest=report.digest,
            payload_json=json.dumps(payload, sort_keys=True, ensure_ascii=False),
            decision_json=json.dumps(
                active_decision.to_dict() if active_decision else {},
                sort_keys=True,
                ensure_ascii=False,
            ),
            committed_ts_ms=int(time.time() * 1000),
        )
        outcome = self._store.commit_mixed_pack(commit)
        # Keep exact in-process group batches for immediate retraction subtraction.
        self._pack_group_batches[report.pack_id] = {
            gid: group.mixed_batch for gid, group in report.groups.items()
        }
        return outcome

    def retract_pack(self, pack_id: str, reason: str = "late-mixed-pack-correction") -> dict[str, Any]:
        row = self._store.retract_mixed_pack(pack_id, reason=reason)
        removed = self._pack_group_batches.pop(pack_id, None)
        return {
            "pack_id": pack_id,
            "retracted": row.retracted,
            "strategy": row.strategy,
            "policy_version": row.policy_version,
            "removed_groups": sorted(removed.keys()) if removed else [],
            "remaining_active_packs": len(self._store.list_active_mixed_packs()),
        }

    def _rebuild_active_batches(self) -> tuple[list[MixedPackCommit], list[str], dict[str, ShardAggregateBatch]]:
        packs = self._store.list_active_mixed_packs()
        merged: dict[str, dict[int, ZoneShardAccumulator]] = {}
        pv_by_gid: dict[str, int] = {}
        ids: list[str] = []
        for commit in packs:
            ids.append(commit.pack_id)
            data = json.loads(commit.payload_json)
            for gid, group_data in data.get("groups", {}).items():
                pv_by_gid[gid] = int(group_data.get("policy_version", commit.policy_version))
                for zone_key, state in group_data.get("zones", {}).items():
                    acc = ZoneShardAccumulator.from_state_dict(state)
                    z_idx = int(zone_key)
                    bucket = merged.setdefault(gid, {})
                    if z_idx in bucket:
                        bucket[z_idx] = self._agg.merge_zone_states(bucket[z_idx], acc)
                    else:
                        bucket[z_idx] = acc
        batches = {
            gid: self._agg.build_batch(
                f"reconcile-{gid}", pv_by_gid.get(gid, 1), zones
            )
            for gid, zones in sorted(merged.items())
        }
        return packs, ids, batches

    def reconcile(
        self,
        reference_batches: Mapping[str, ShardAggregateBatch] | None = None,
    ) -> ReconciliationReport:
        """Replay active mixed-pack checkpoints and rebuild deterministic per-group state."""
        packs, ids, batches_first = self._rebuild_active_batches()
        digest_first = self._combined_digest(batches_first)
        _, _, batches_second = self._rebuild_active_batches()
        digest_second = self._combined_digest(batches_second)
        reproduced = digest_first == digest_second

        snapshots = {
            gid: {str(z): acc.to_snapshot().to_dict() for z, acc in sorted(batch.zone_states.items())}
            for gid, batch in sorted(batches_first.items())
        }
        all_packs = self._store.list_mixed_packs(include_retracted=True)
        retracted_count = len(all_packs) - len(packs)
        audit_counts = self._store.count_audit_events()

        max_ref_delta: float | None = None
        reference_digest: str | None = None
        digest_match: bool | None = None
        passed = reproduced
        if reference_batches is not None:
            reference_digest = self._combined_digest(reference_batches)
            digest_match = digest_first == reference_digest
            max_ref_delta = 0.0
            for gid, ref_batch in reference_batches.items():
                rebuilt = batches_first.get(gid)
                if rebuilt is None:
                    max_ref_delta = float("inf")
                    continue
                mean_d, var_d = self._compare_batches(ref_batch, rebuilt)
                max_ref_delta = max(max_ref_delta, mean_d, var_d)
            passed = passed and max_ref_delta <= 1e-12

        return ReconciliationReport(
            db_path=getattr(self._store, "db_path", ":memory:"),
            pack_count=len(packs),
            replayed_pack_ids=tuple(ids),
            retracted_pack_count=retracted_count,
            reproduced=reproduced,
            reconcile_digest=digest_first,
            second_digest=digest_second,
            group_snapshots=snapshots,
            audit_event_counts=audit_counts,
            max_reference_delta=max_ref_delta,
            reference_digest=reference_digest,
            digest_matches_reference=digest_match,
            passed=passed,
        )

    # ------------------------------------------------------------- memory

    @staticmethod
    def measure_grouped_memory(
        *,
        coils_per_grade: int = 4,
        zones_per_coil: int = 6,
        frames_per_zone: int = 4,
        chunk_size: int = 24,
    ) -> tuple[float, float, float]:
        """Tracemalloc peak KiB for streaming grouped folds at N and 2N (state O(G*Z))."""
        intake = StripCoilIntakeService()
        aggregator = AirKnifeShardAggregator()
        catalog = default_grade_catalog()

        def _peak(cpg: int) -> float:
            scenario = MixedPackingService.generate_mixed_grade_scenario(
                coils_per_grade=cpg,
                zones_per_coil=zones_per_coil,
                frames_per_zone=frames_per_zone,
                include_decoys=False,
            )
            frames = list(scenario.frames)
            wm = scenario.watermark_ms
            tracemalloc.start()
            running: dict[str, dict[int, ZoneShardAccumulator]] = {}
            for start in range(0, len(frames), chunk_size):
                in_res = intake.ingest_frames(frames[start : start + chunk_size], IntakeConfig(watermark_ms=wm))
                for frame in in_res.canonical_frames:
                    profile = catalog.get(frame.packing_group_id)
                    gap_nominal = profile.gap_nominal_mm if profile else 1.15
                    bucket = running.setdefault(frame.packing_group_id, {})
                    acc = bucket.get(frame.zone_idx) or aggregator.empty_accumulator(frame.zone_idx)
                    bucket[frame.zone_idx] = aggregator.add_point(
                        acc,
                        frame.canonical_key(),
                        frame.coating_gsm,
                        frame.air_pressure_kpa,
                        frame.lip_gap_mm - gap_nominal,
                    )
            _, peak_bytes = tracemalloc.get_traced_memory()
            tracemalloc.stop()
            return peak_bytes / 1024.0

        peak_n = _peak(coils_per_grade)
        peak_2n = _peak(coils_per_grade * 2)
        ratio = peak_2n / max(1.0, peak_n)
        return peak_n, peak_2n, ratio

    # ------------------------------------------------------------- full acceptance

    @classmethod
    def run_full_verification(
        cls,
        *,
        coils_per_grade: int = 4,
        zones_per_coil: int = 6,
        frames_per_zone: int = 4,
        budget_ms: float = 1000.0,
        num_packs: int = 6,
    ) -> MixedPackingVerificationReport:
        """Run every phase-2 acceptance check and return a serializable report."""
        scenario = cls.generate_mixed_grade_scenario(
            coils_per_grade=coils_per_grade,
            zones_per_coil=zones_per_coil,
            frames_per_zone=frames_per_zone,
            include_decoys=True,
        )
        catalog = {p.packing_group_id: p for p in scenario.profiles}
        adjudicator = PackingAdjudicator()
        decision = adjudicator.adjudicate(
            list(scenario.items),
            PackingAdjudicationConfig.default(),
            catalog,
            now_ms=1_700_000_000_000,
        )

        service = cls()
        try:
            report = service.reduce_mixed_pack(
                "verify-full-pack",
                scenario.frames,
                scenario.watermark_ms,
                catalog=catalog,
                budget_ms=budget_ms,
                strategy=decision.selected_strategy,
            )
            group_parity, five_regime_max = service.verify_grouped_five_regime(
                scenario.frames, scenario.watermark_ms, catalog
            )
        finally:
            service.close()

        group_align_max = max(
            (
                max(g.max_mean_delta, g.max_variance_delta, g.max_param_delta)
                for g in report.groups.values()
            ),
            default=0.0,
        )
        parity_max_delta = max(group_align_max, five_regime_max)
        parity_passed = parity_max_delta <= 1e-12 and all(
            g.parity_passed for g in report.groups.values()
        ) and all(item["passed"] for item in group_parity)

        zc_results = report.zero_contribution
        zc_verified = bool(zc_results) and all(r["verified"] for r in zc_results.values())
        zc_max_delta = max((r["max_delta"] for r in zc_results.values()), default=0.0)

        peak_n, peak_2n, memory_ratio = cls.measure_grouped_memory(
            coils_per_grade=coils_per_grade,
            zones_per_coil=zones_per_coil,
            frames_per_zone=frames_per_zone,
        )
        memory_bounded = memory_ratio < 3.0

        # ---- Out-of-order concurrent commits + idempotent replay + retraction + power-loss restart
        concurrency_ok = False
        replay_ok = False
        retraction_max_delta = 0.0
        retraction_ok = False
        restart_report: ReconciliationReport | None = None
        concurrency_packs = max(2, int(num_packs))

        with tempfile.TemporaryDirectory(prefix="galv-mixed-") as tmp_dir:
            db_path = os.path.join(tmp_dir, "mixed_packing.db")
            disk_store = GalvPolicyStore(db_path)
            disk_service = cls(store=disk_store)
            try:
                buckets = StripCoilIntakeService().partition_by_shard(
                    list(scenario.frames), concurrency_packs
                )
                submission_order = list(range(concurrency_packs))
                random.Random(2611).shuffle(submission_order)

                def _commit_bucket(index: int) -> tuple[int, Any]:
                    pack_report = disk_service.reduce_mixed_pack(
                        f"cc-pack-{index}",
                        buckets[index],
                        scenario.watermark_ms,
                        catalog=catalog,
                        budget_ms=budget_ms,
                    )
                    outcome = disk_service.commit_report(pack_report)
                    return index, outcome

                with ThreadPoolExecutor(max_workers=concurrency_packs) as pool:
                    commit_results = list(pool.map(_commit_bucket, submission_order))
                applied_flags = [outcome.applied for _, outcome in commit_results]
                concurrency_ok = len(commit_results) == concurrency_packs and all(applied_flags)

                replay_report = disk_service.reduce_mixed_pack(
                    "cc-pack-0", buckets[0], scenario.watermark_ms, catalog=catalog,
                    budget_ms=budget_ms,
                )
                replay_outcome = disk_service.commit_report(replay_report)
                replay_ok = bool(replay_outcome.idempotent_replay and not replay_outcome.applied)

                disk_service.retract_pack("cc-pack-2", reason="late-readings-after-checkpoint")
                remaining_frames = [
                    frame
                    for index, bucket in enumerate(buckets)
                    if index != 2
                    for frame in bucket
                ]
                reference_report = disk_service.reduce_mixed_pack(
                    "ref-remaining-after-retract",
                    remaining_frames,
                    scenario.watermark_ms,
                    catalog=catalog,
                    budget_ms=budget_ms,
                    check_zero_contribution=False,
                )
                reference_batches = {
                    gid: group.mixed_batch
                    for gid, group in reference_report.groups.items()
                }
                after_retract = disk_service.reconcile(reference_batches=reference_batches)
                retraction_max_delta = after_retract.max_reference_delta or 0.0
                retraction_ok = retraction_max_delta <= 1e-12 and after_retract.passed
            finally:
                # Flush/close WAL handles before the power-loss restart reopen.
                disk_store.close()

            reopened_store = GalvPolicyStore(db_path)
            try:
                restart_service = cls(store=reopened_store)
                restart_report = restart_service.reconcile(reference_batches=reference_batches)
            finally:
                reopened_store.close()

        assert restart_report is not None
        summary = {
            "grade_groups": sorted(catalog.keys()),
            "scenario_frame_count": len(scenario.frames),
            "active_frame_count": report.total_active_count,
            "reject_counts": report.reject_counts,
            "selected_strategy": decision.selected_strategy,
            "decision_utilities": {o.strategy: round(o.utility_score, 6) for o in decision.options},
            "concurrency_packs": concurrency_packs,
            "restart_active_packs": restart_report.pack_count,
            "restart_replayed_ids": list(restart_report.replayed_pack_ids),
            "zero_contribution_classes": sorted(zc_results.keys()),
            "accumulator_state_shape": "O(packing_groups * zones)",
        }
        passed = (
            parity_passed
            and zc_verified
            and report.within_budget
            and memory_bounded
            and concurrency_ok
            and replay_ok
            and retraction_ok
            and restart_report.passed
            and (restart_report.max_reference_delta or 0.0) <= 1e-12
        )
        return MixedPackingVerificationReport(
            passed=passed,
            decision=decision,
            group_parity=group_parity,
            parity_max_delta=parity_max_delta,
            zero_contribution_verified=zc_verified,
            zero_contribution_max_delta=zc_max_delta,
            elapsed_ms=report.elapsed_ms,
            budget_ms=report.budget_ms,
            within_budget=report.within_budget,
            memory_peak_n_kib=peak_n,
            memory_peak_2n_kib=peak_2n,
            memory_growth_ratio=memory_ratio,
            memory_bounded=memory_bounded,
            concurrency_packs=concurrency_packs,
            concurrency_ok=concurrency_ok,
            idempotent_replay_ok=replay_ok,
            restart_reconcile=restart_report,
            retraction_max_delta=retraction_max_delta,
            retraction_ok=retraction_ok,
            summary=summary,
        )

    # ------------------------------------------------- vocabulary aliases

    def plan_packing(
        self,
        items: Sequence[CoilPackingItem | dict[str, Any]],
        config: PackingAdjudicationConfig | dict[str, Any] | None = None,
        catalog: Mapping[str, GradeProfile] | None = None,
        evidence: Mapping[str, Any] | None = None,
    ) -> PackingDecision:
        """Alias for :meth:`adjudicate` (system ruling with written basis)."""
        return self.adjudicate(items, config, catalog, evidence)

    def pack_mixed_batch(
        self,
        pack_id: str,
        frames: Sequence[CoilGaugeFrame],
        watermark_ms: int,
        **kwargs: Any,
    ) -> MixedPackingReport:
        """Alias for :meth:`reduce_mixed_pack` (group-isolated mixed reduction)."""
        return self.reduce_mixed_pack(pack_id, frames, watermark_ms, **kwargs)

    @classmethod
    def run_verification(cls, **kwargs: Any) -> MixedPackingVerificationReport:
        """Alias for :meth:`run_full_verification`."""
        return cls.run_full_verification(**kwargs)
