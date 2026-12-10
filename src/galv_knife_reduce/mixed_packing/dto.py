"""Data transfer objects for cross-grade mixed welded strip packing.

The phase-2 capability keeps every zinc coating grade (``packing_group_id``) as an
independent reduction group inside one welded mixed batch, then lets the system
adjudicate between continuous mixed rolling and splitting by grade with an
evidence-backed decision.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Sequence

from ..airknife_shard_agg.dto import ShardAggregateBatch
from ..galv_policy_store.dto import GalvPolicyVersion


class MixedPackingValidationError(ValueError):
    """Raised when a mixed packing plan or payload is structurally invalid."""


class PackingStrategy(str, Enum):
    """Adjudicated packing mode for a multi-grade welded coil plan."""

    MIXED = "mixed"
    SPLIT_BY_GRADE = "split_by_grade"


# Accepted external spellings for the two adjudicated strategies.
STRATEGY_ALIASES: dict[str, str] = {
    "mixed": PackingStrategy.MIXED.value,
    "mixed_continuous": PackingStrategy.MIXED.value,
    "mixed_batch": PackingStrategy.MIXED.value,
    "mixed_rolling": PackingStrategy.MIXED.value,
    "mixed_packing": PackingStrategy.MIXED.value,
    "continuous_mixed": PackingStrategy.MIXED.value,
    "混批": PackingStrategy.MIXED.value,
    "混批连轧": PackingStrategy.MIXED.value,
    "混焊连轧": PackingStrategy.MIXED.value,
    "split_by_grade": PackingStrategy.SPLIT_BY_GRADE.value,
    "split": PackingStrategy.SPLIT_BY_GRADE.value,
    "by_grade": PackingStrategy.SPLIT_BY_GRADE.value,
    "separate_by_grade": PackingStrategy.SPLIT_BY_GRADE.value,
    "split_per_grade": PackingStrategy.SPLIT_BY_GRADE.value,
    "grade_split": PackingStrategy.SPLIT_BY_GRADE.value,
    "逐牌拆开": PackingStrategy.SPLIT_BY_GRADE.value,
    "按牌号拆分": PackingStrategy.SPLIT_BY_GRADE.value,
}


def normalize_strategy(value: str | PackingStrategy | None) -> str:
    """Normalize a strategy label (including Chinese aliases) to the canonical id."""
    if value is None:
        return PackingStrategy.MIXED.value
    if isinstance(value, PackingStrategy):
        return value.value
    key = str(value).strip().lower()
    if key in STRATEGY_ALIASES:
        return STRATEGY_ALIASES[key]
    if str(value).strip() in STRATEGY_ALIASES:
        return STRATEGY_ALIASES[str(value).strip()]
    raise MixedPackingValidationError(f"unknown packing strategy: {value!r}")


@dataclass(frozen=True)
class GradeProfile:
    """Per zinc-grade recipe profile: target coating and nominal air-knife settings."""

    packing_group_id: str
    grade_code: str
    target_gsm: float
    baseline_offset_gsm: float | None = None
    pressure_nominal_kpa: float = 34.0
    gap_nominal_mm: float = 1.15
    dross_z_threshold: float = 2.75
    step_lr: float = 0.08
    grad_clip: float = 0.45
    decay_factor: float = 0.92
    min_batch_length_m: float = 1200.0
    description: str = ""

    def __post_init__(self) -> None:
        if not str(self.packing_group_id).strip():
            raise MixedPackingValidationError("packing_group_id must be non-empty")
        if self.target_gsm <= 0.0:
            raise MixedPackingValidationError(f"grade {self.packing_group_id} target_gsm must be positive")

    def to_dict(self) -> dict[str, Any]:
        return {
            "packing_group_id": self.packing_group_id,
            "grade_code": self.grade_code,
            "target_gsm": self.target_gsm,
            "baseline_offset_gsm": self.baseline_offset_gsm,
            "pressure_nominal_kpa": self.pressure_nominal_kpa,
            "gap_nominal_mm": self.gap_nominal_mm,
            "dross_z_threshold": self.dross_z_threshold,
            "step_lr": self.step_lr,
            "grad_clip": self.grad_clip,
            "decay_factor": self.decay_factor,
            "min_batch_length_m": self.min_batch_length_m,
            "description": self.description,
        }

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> GradeProfile:
        try:
            group_id = str(
                payload.get("packing_group_id")
                or payload.get("group_id")
                or payload.get("grade_id")
                or payload.get("grade_code")
                or payload.get("grade")
            ).strip()
            return cls(
                packing_group_id=group_id,
                grade_code=str(payload.get("grade_code") or group_id).strip(),
                target_gsm=float(payload["target_gsm"]),
                baseline_offset_gsm=(
                    float(payload["baseline_offset_gsm"])
                    if payload.get("baseline_offset_gsm") is not None
                    else None
                ),
                pressure_nominal_kpa=float(payload.get("pressure_nominal_kpa", 34.0)),
                gap_nominal_mm=float(payload.get("gap_nominal_mm", 1.15)),
                dross_z_threshold=float(payload.get("dross_z_threshold", 2.75)),
                step_lr=float(payload.get("step_lr", 0.08)),
                grad_clip=float(payload.get("grad_clip", 0.45)),
                decay_factor=float(payload.get("decay_factor", 0.92)),
                min_batch_length_m=float(payload.get("min_batch_length_m", 1200.0)),
                description=str(payload.get("description", "")),
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise MixedPackingValidationError(f"invalid grade profile: {exc}") from exc

    def to_policy(self, version: int = 1, created_ts_ms: int = 0) -> GalvPolicyVersion:
        """Build the versioned policy snapshot used by this grade's isolated param stepper."""
        return GalvPolicyVersion(
            version=int(version),
            policy_name=f"grade-{self.grade_code}-recipe",
            target_gsm=self.target_gsm,
            baseline_offset_gsm=(
                self.baseline_offset_gsm
                if self.baseline_offset_gsm is not None
                else self.target_gsm
            ),
            pressure_nominal_kpa=self.pressure_nominal_kpa,
            gap_nominal_mm=self.gap_nominal_mm,
            dross_z_threshold=self.dross_z_threshold,
            step_lr=self.step_lr,
            grad_clip=self.grad_clip,
            decay_factor=self.decay_factor,
            created_ts_ms=int(created_ts_ms),
            is_active=False,
        )


def default_grade_catalog() -> dict[str, GradeProfile]:
    """Built-in three-grade catalog matching the canonical mixed-weld scenario (Z80/Z120/Z275)."""
    profiles = (
        GradeProfile(
            packing_group_id="Z80",
            grade_code="Z80",
            target_gsm=80.0,
            pressure_nominal_kpa=33.0,
            gap_nominal_mm=1.30,
            min_batch_length_m=1200.0,
            description="low-zinc Z80 light coating",
        ),
        GradeProfile(
            packing_group_id="Z120",
            grade_code="Z120",
            target_gsm=120.0,
            pressure_nominal_kpa=34.0,
            gap_nominal_mm=1.15,
            min_batch_length_m=1200.0,
            description="standard Z120 coating",
        ),
        GradeProfile(
            packing_group_id="Z275",
            grade_code="Z275",
            target_gsm=275.0,
            pressure_nominal_kpa=36.5,
            gap_nominal_mm=1.02,
            min_batch_length_m=1200.0,
            description="high-zinc Z275 heavy coating",
        ),
    )
    return {p.packing_group_id: p for p in profiles}


@dataclass(frozen=True)
class CoilPackingItem:
    """One coil in a mixed-weld packing plan."""

    coil_id: str
    packing_group_id: str
    grade_code: str = ""
    target_gsm: float | None = None
    length_m: float = 0.0
    frame_count: int = 0
    order_hint: int = 0

    def __post_init__(self) -> None:
        if not str(self.coil_id).strip():
            raise MixedPackingValidationError("coil_id must be non-empty")
        if not str(self.packing_group_id).strip():
            raise MixedPackingValidationError(f"coil {self.coil_id} requires packing_group_id")
        if self.length_m < 0.0:
            raise MixedPackingValidationError(f"coil {self.coil_id} length_m must be non-negative")

    def to_dict(self) -> dict[str, Any]:
        return {
            "coil_id": self.coil_id,
            "packing_group_id": self.packing_group_id,
            "grade_code": self.grade_code,
            "target_gsm": self.target_gsm,
            "length_m": self.length_m,
            "frame_count": self.frame_count,
            "order_hint": self.order_hint,
        }

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> CoilPackingItem:
        try:
            group_id = str(
                payload.get("packing_group_id")
                or payload.get("group_id")
                or payload.get("grade_id")
                or payload.get("zinc_grade")
                or payload.get("coating_grade")
                or payload.get("grade")
                or "default"
            ).strip()
            return cls(
                coil_id=str(payload["coil_id"]).strip(),
                packing_group_id=group_id,
                grade_code=str(payload.get("grade_code") or group_id).strip(),
                target_gsm=(float(payload["target_gsm"]) if payload.get("target_gsm") is not None else None),
                length_m=float(payload.get("length_m", payload.get("strip_length_m", 0.0))),
                frame_count=int(payload.get("frame_count", 0)),
                order_hint=int(payload.get("order_hint", 0)),
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise MixedPackingValidationError(f"invalid coil packing item: {exc}") from exc


@dataclass(frozen=True)
class PackingAdjudicationConfig:
    """Transparent weights, cost assumptions, and hard gates for the pack-vs-split adjudication."""

    line_speed_mpm: float = 135.0
    setup_overhead_ms_per_batch: float = 18_000.0
    transition_stabilize_ms: float = 12_000.0
    fragment_batch_cost_ms: float = 1_200_000.0
    min_batch_length_m: float = 1200.0
    max_cross_grade_risk: float = 0.35
    max_target_spread_gsm: float = 220.0
    isolation_risk_discount: float = 0.65
    budget_processing_ms: float = 1000.0
    throughput_weight: float = 0.45
    batch_economy_weight: float = 0.35
    risk_weight: float = 0.20
    tie_break_prefer: str = PackingStrategy.MIXED.value
    allow_reorder_into_blocks: bool = True

    def __post_init__(self) -> None:
        if self.line_speed_mpm <= 0:
            raise MixedPackingValidationError("line_speed_mpm must be positive")
        total_w = self.throughput_weight + self.batch_economy_weight + self.risk_weight
        if abs(total_w - 1.0) > 1e-9 and total_w > 0:
            # Normalize at use site; keep the declared defaults summing to one but allow callers.
            object.__setattr__(self, "throughput_weight", self.throughput_weight / total_w)
            object.__setattr__(self, "batch_economy_weight", self.batch_economy_weight / total_w)
            object.__setattr__(self, "risk_weight", self.risk_weight / total_w)

    @staticmethod
    def default() -> PackingAdjudicationConfig:
        return PackingAdjudicationConfig()

    def to_dict(self) -> dict[str, Any]:
        return {
            "line_speed_mpm": self.line_speed_mpm,
            "setup_overhead_ms_per_batch": self.setup_overhead_ms_per_batch,
            "transition_stabilize_ms": self.transition_stabilize_ms,
            "fragment_batch_cost_ms": self.fragment_batch_cost_ms,
            "min_batch_length_m": self.min_batch_length_m,
            "max_cross_grade_risk": self.max_cross_grade_risk,
            "max_target_spread_gsm": self.max_target_spread_gsm,
            "isolation_risk_discount": self.isolation_risk_discount,
            "budget_processing_ms": self.budget_processing_ms,
            "throughput_weight": round(self.throughput_weight, 6),
            "batch_economy_weight": round(self.batch_economy_weight, 6),
            "risk_weight": round(self.risk_weight, 6),
            "tie_break_prefer": self.tie_break_prefer,
            "allow_reorder_into_blocks": self.allow_reorder_into_blocks,
        }

    @classmethod
    def from_dict(cls, payload: dict[str, Any] | None) -> PackingAdjudicationConfig:
        if not payload:
            return cls.default()
        known = {f for f in cls.__dataclass_fields__}  # type: ignore[attr-defined]
        kwargs = {k: v for k, v in payload.items() if k in known}
        return cls(**kwargs)


@dataclass(frozen=True)
class PackingOptionScore:
    """Measured metrics and normalized utility for one candidate packing strategy."""

    strategy: str
    label: str
    feasible: bool
    batch_count: int
    grade_group_count: int
    sequential_transition_count: int
    cross_grade_transition_count: int
    fragment_batch_count: int
    total_length_m: float
    run_duration_ms: float
    setup_cost_ms: float
    transition_cost_ms: float
    fragment_cost_ms: float
    total_estimated_ms: float
    estimated_coils_per_hour: float
    cross_grade_risk_score: float
    throughput_score: float
    batch_economy_score: float
    risk_utility_score: float
    utility_score: float
    constraint_violations: tuple[str, ...] = ()
    metrics: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "strategy": self.strategy,
            "label": self.label,
            "feasible": self.feasible,
            "batch_count": self.batch_count,
            "grade_group_count": self.grade_group_count,
            "sequential_transition_count": self.sequential_transition_count,
            "cross_grade_transition_count": self.cross_grade_transition_count,
            "fragment_batch_count": self.fragment_batch_count,
            "total_length_m": round(self.total_length_m, 3),
            "run_duration_ms": round(self.run_duration_ms, 3),
            "setup_cost_ms": round(self.setup_cost_ms, 3),
            "transition_cost_ms": round(self.transition_cost_ms, 3),
            "fragment_cost_ms": round(self.fragment_cost_ms, 3),
            "total_estimated_ms": round(self.total_estimated_ms, 3),
            "estimated_coils_per_hour": round(self.estimated_coils_per_hour, 2),
            "cross_grade_risk_score": round(self.cross_grade_risk_score, 6),
            "throughput_score": round(self.throughput_score, 6),
            "batch_economy_score": round(self.batch_economy_score, 6),
            "risk_utility_score": round(self.risk_utility_score, 6),
            "utility_score": round(self.utility_score, 6),
            "constraint_violations": list(self.constraint_violations),
            "metrics": self.metrics,
        }


@dataclass(frozen=True)
class PackingDecision:
    """System adjudication result with the selected strategy and full evidence basis."""

    decision_id: str
    selected_strategy: str
    selected_label: str
    feasible: bool
    options: tuple[PackingOptionScore, ...]
    basis: tuple[str, ...]
    evidence: dict[str, Any]
    recommended_sequence: tuple[str, ...]
    grade_blocks: tuple[dict[str, Any], ...]
    config_digest: str
    created_ts_ms: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "decision_id": self.decision_id,
            "selected_strategy": self.selected_strategy,
            "selected_label": self.selected_label,
            "feasible": self.feasible,
            "options": [o.to_dict() for o in self.options],
            "basis": list(self.basis),
            "evidence": self.evidence,
            "recommended_sequence": list(self.recommended_sequence),
            "grade_blocks": list(self.grade_blocks),
            "config_digest": self.config_digest,
            "created_ts_ms": self.created_ts_ms,
        }


@dataclass(frozen=True)
class GroupPackingResult:
    """Per-grade group reduction aligned with that grade's independent whole-batch reduction."""

    packing_group_id: str
    grade_code: str
    target_gsm: float
    active_count: int
    mixed_digest: str
    independent_digest: str
    max_mean_delta: float
    max_variance_delta: float
    max_param_delta: float
    parity_passed: bool
    mixed_batch: ShardAggregateBatch
    independent_batch: ShardAggregateBatch | None = None
    grade_param_offsets: dict[str, dict[str, Any]] = field(default_factory=dict)
    independent_param_offsets: dict[str, dict[str, Any]] = field(default_factory=dict)
    zero_contribution_verified: bool = False
    zero_contribution_max_delta: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        return {
            "packing_group_id": self.packing_group_id,
            "grade_code": self.grade_code,
            "target_gsm": self.target_gsm,
            "active_count": self.active_count,
            "mixed_digest": self.mixed_digest,
            "independent_digest": self.independent_digest,
            "max_mean_delta": self.max_mean_delta,
            "max_variance_delta": self.max_variance_delta,
            "max_param_delta": self.max_param_delta,
            "parity_passed": self.parity_passed,
            "mixed_batch": self.mixed_batch.to_dict(),
            "independent_batch": self.independent_batch.to_dict() if self.independent_batch else None,
            "grade_param_offsets": self.grade_param_offsets,
            "independent_param_offsets": self.independent_param_offsets,
            "zero_contribution_verified": self.zero_contribution_verified,
            "zero_contribution_max_delta": self.zero_contribution_max_delta,
        }


@dataclass(frozen=True)
class MixedPackingReport:
    """Full grouped reduction report for one mixed welded pack."""

    pack_id: str
    watermark_ms: int
    strategy: str
    group_count: int
    total_active_count: int
    groups: dict[str, GroupPackingResult]
    reject_counts: dict[str, int]
    zero_contribution: dict[str, dict[str, Any]]
    elapsed_ms: float
    budget_ms: float
    within_budget: bool
    digest: str
    decision: PackingDecision | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "pack_id": self.pack_id,
            "watermark_ms": self.watermark_ms,
            "strategy": self.strategy,
            "group_count": self.group_count,
            "total_active_count": self.total_active_count,
            "digest": self.digest,
            "elapsed_ms": round(self.elapsed_ms, 4),
            "budget_ms": self.budget_ms,
            "within_budget": self.within_budget,
            "reject_counts": self.reject_counts,
            "zero_contribution": self.zero_contribution,
            "groups": {gid: g.to_dict() for gid, g in sorted(self.groups.items())},
            "decision": self.decision.to_dict() if self.decision else None,
        }


@dataclass(frozen=True)
class ReconciliationReport:
    """Restart reconciliation result rebuilt from SQLite WAL mixed-pack checkpoints."""

    db_path: str
    pack_count: int
    replayed_pack_ids: tuple[str, ...]
    retracted_pack_count: int
    reproduced: bool
    reconcile_digest: str
    second_digest: str
    group_snapshots: dict[str, dict[str, dict[str, Any]]]
    audit_event_counts: dict[str, int]
    passed: bool
    max_reference_delta: float | None = None
    reference_digest: str | None = None
    digest_matches_reference: bool | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "db_path": self.db_path,
            "pack_count": self.pack_count,
            "replayed_pack_ids": list(self.replayed_pack_ids),
            "retracted_pack_count": self.retracted_pack_count,
            "reproduced": self.reproduced,
            "reconcile_digest": self.reconcile_digest,
            "second_digest": self.second_digest,
            "group_snapshots": self.group_snapshots,
            "audit_event_counts": self.audit_event_counts,
            "passed": self.passed,
            "max_reference_delta": self.max_reference_delta,
            "reference_digest": self.reference_digest,
            "digest_matches_reference": self.digest_matches_reference,
        }


@dataclass(frozen=True)
class MixedGradeScenario:
    """Deterministic canonical multi-grade welded scenario with mask decoys."""

    frames: tuple[Any, ...]
    items: tuple[CoilPackingItem, ...]
    profiles: tuple[GradeProfile, ...]
    watermark_ms: int
    coil_grade: dict[str, str]

    def grade_of(self, coil_id: str) -> str:
        return self.coil_grade[coil_id]


@dataclass(frozen=True)
class MixedPackingVerificationReport:
    """End-to-end phase-2 acceptance report: parity, zero-contribution, adjudication, budget, memory, replay."""

    passed: bool
    decision: PackingDecision
    group_parity: tuple[dict[str, Any], ...]
    parity_max_delta: float
    zero_contribution_verified: bool
    zero_contribution_max_delta: float
    elapsed_ms: float
    budget_ms: float
    within_budget: bool
    memory_peak_n_kib: float
    memory_peak_2n_kib: float
    memory_growth_ratio: float
    memory_bounded: bool
    concurrency_packs: int
    concurrency_ok: bool
    idempotent_replay_ok: bool
    restart_reconcile: ReconciliationReport
    retraction_max_delta: float
    retraction_ok: bool
    summary: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return {
            "mode": "mixed-pack-verification",
            "passed": self.passed,
            "decision": self.decision.to_dict(),
            "group_parity": list(self.group_parity),
            "parity_max_delta": self.parity_max_delta,
            "zero_contribution_verified": self.zero_contribution_verified,
            "zero_contribution_max_delta": self.zero_contribution_max_delta,
            "elapsed_ms": round(self.elapsed_ms, 4),
            "budget_ms": self.budget_ms,
            "within_budget": self.within_budget,
            "memory_peak_n_kib": round(self.memory_peak_n_kib, 2),
            "memory_peak_2n_kib": round(self.memory_peak_2n_kib, 2),
            "memory_growth_ratio": round(self.memory_growth_ratio, 3),
            "memory_bounded": self.memory_bounded,
            "concurrency_packs": self.concurrency_packs,
            "concurrency_ok": self.concurrency_ok,
            "idempotent_replay_ok": self.idempotent_replay_ok,
            "restart_reconcile": self.restart_reconcile.to_dict(),
            "retraction_max_delta": self.retraction_max_delta,
            "retraction_ok": self.retraction_ok,
            "summary": self.summary,
        }
