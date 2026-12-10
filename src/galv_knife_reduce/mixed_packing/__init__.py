"""Phase-2 mixed dynamic micro-batch packing subpackage.

Cross-grade (multi zinc-coating-grade) steel coils welded into one mixed strip are
reduced through independent ``packing_group_id`` groups with strict zero-contribution
masks, five-regime equivalence to each grade's independent whole batch, SQLite WAL
restart reconciliation, bounded O(groups*zones) memory, and an evidence-backed
mixed-vs-split adjudication.
"""

from .dto import (
    CoilPackingItem,
    GradeProfile,
    GroupPackingResult,
    MixedPackingReport,
    MixedPackingValidationError,
    MixedGradeScenario,
    MixedPackingVerificationReport,
    PackingAdjudicationConfig,
    PackingDecision,
    PackingOptionScore,
    PackingStrategy,
    ReconciliationReport,
    default_grade_catalog,
    normalize_strategy,
)
from .facade import MixedPackingService, PackingAdjudicator

__all__ = [
    "CoilPackingItem",
    "GradeProfile",
    "GroupPackingResult",
    "MixedPackingReport",
    "MixedPackingService",
    "MixedPackingValidationError",
    "MixedGradeScenario",
    "MixedPackingVerificationReport",
    "PackingAdjudicationConfig",
    "PackingAdjudicator",
    "PackingDecision",
    "PackingOptionScore",
    "PackingStrategy",
    "ReconciliationReport",
    "default_grade_catalog",
    "normalize_strategy",
]

# Descriptive aliases for callers that prefer the planning vocabulary.
MixedPackingPlanner = PackingAdjudicator
MixedPackingAggregator = MixedPackingService
MixedPackingSuite = MixedPackingService
