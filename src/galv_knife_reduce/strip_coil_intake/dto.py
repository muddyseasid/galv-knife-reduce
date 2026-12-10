"""Data transfer objects for strip coil coating gauge frame intake."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any


class IntakeValidationError(ValueError):
    """Raised when an incoming strip coil payload is structurally invalid."""


class FrameRejectReason(str, Enum):
    """Explicit mask or fence reason causing a frame to contribute zero weight."""

    FUTURE_WATERMARK = "future_watermark"
    WELD_SEAM = "weld_seam"
    PADDING_SLOT = "padding_slot"
    EXPLICIT_MASK = "explicit_mask"
    NON_FINITE_SENSOR = "non_finite_sensor"
    SENTINEL_MISSING = "sentinel_missing"
    OUT_OF_RANGE_ZONE = "out_of_range_zone"
    NEGATIVE_SPEED = "negative_speed"
    EMPTY_MEASUREMENT = "empty_measurement"
    LATE_READING = "late_reading"


@dataclass(frozen=True)
class CoilGaugeFrame:
    """Single XRF/air-knife measurement frame for one steel coil zone."""

    coil_id: str
    zone_idx: int
    ts_ms: int
    coating_gsm: float
    air_pressure_kpa: float
    strip_speed_mpm: float
    lip_gap_mm: float
    dross_logit: float = 0.0
    is_weld_seam: bool = False
    is_padding: bool = False
    mask_valid: bool = True
    shard_id: str = "shard-0"
    # Phase-2 mixed grade packing: stable group key (zinc coating grade / packing group).
    packing_group_id: str = "default"
    # Empty XRF measurement (no strip in gauge aperture) and explicitly late readings.
    is_empty_measurement: bool = False
    is_late_reading: bool = False
    # Optional short grade alias (e.g. "Z275"); folded into packing_group_id when unset.
    grade: str | None = None

    def __post_init__(self) -> None:
        if self.grade is not None and str(self.grade).strip():
            grade_value = str(self.grade).strip()
            if not str(self.packing_group_id).strip() or self.packing_group_id == "default":
                object.__setattr__(self, "packing_group_id", grade_value)

    def canonical_key(self) -> tuple[str, int, int]:
        """Deterministic merge key invariant across batch splits and shuffles."""
        return (self.coil_id, self.zone_idx, self.ts_ms)

    def to_dict(self) -> dict[str, Any]:
        return {
            "coil_id": self.coil_id,
            "zone_idx": self.zone_idx,
            "ts_ms": self.ts_ms,
            "coating_gsm": self.coating_gsm,
            "air_pressure_kpa": self.air_pressure_kpa,
            "strip_speed_mpm": self.strip_speed_mpm,
            "lip_gap_mm": self.lip_gap_mm,
            "dross_logit": self.dross_logit,
            "is_weld_seam": self.is_weld_seam,
            "is_padding": self.is_padding,
            "mask_valid": self.mask_valid,
            "shard_id": self.shard_id,
            "packing_group_id": self.packing_group_id,
            "is_empty_measurement": self.is_empty_measurement,
            "is_late_reading": self.is_late_reading,
            "grade": self.grade,
        }

    # Accepted payload aliases for the grade/group key used by phase-2 mixed packing APIs.
    _GROUP_KEY_ALIASES: tuple[str, ...] = (
        "packing_group_id",
        "packing_group",
        "packing_group_key",
        "group_id",
        "grade_id",
        "zinc_grade",
        "coating_grade",
        "grade",
    )

    @classmethod
    def _extract_group_id(cls, payload: dict[str, Any]) -> str:
        for key in cls._GROUP_KEY_ALIASES:
            if key in payload and payload[key] is not None:
                value = str(payload[key]).strip()
                if value:
                    return value
        return "default"

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> CoilGaugeFrame:
        try:
            coil_id = str(payload["coil_id"]).strip()
            if not coil_id:
                raise IntakeValidationError("coil_id must be a non-empty string")
            return cls(
                coil_id=coil_id,
                zone_idx=int(payload["zone_idx"]),
                ts_ms=int(payload["ts_ms"]),
                coating_gsm=float(payload["coating_gsm"]),
                air_pressure_kpa=float(payload["air_pressure_kpa"]),
                strip_speed_mpm=float(payload["strip_speed_mpm"]),
                lip_gap_mm=float(payload["lip_gap_mm"]),
                dross_logit=float(payload.get("dross_logit", 0.0)),
                is_weld_seam=bool(payload.get("is_weld_seam", False)),
                is_padding=bool(payload.get("is_padding", False)),
                mask_valid=bool(payload.get("mask_valid", True)),
                shard_id=str(payload.get("shard_id", "shard-0")),
                packing_group_id=cls._extract_group_id(payload),
                is_empty_measurement=bool(payload.get("is_empty_measurement", False)),
                is_late_reading=bool(payload.get("is_late_reading", False)),
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise IntakeValidationError(f"invalid coil gauge frame: {exc}") from exc


@dataclass(frozen=True)
class IntakeConfig:
    """Causal watermark fence and sensor hygiene configuration."""

    watermark_ms: int
    max_zone_idx: int = 31
    sentinel_values: tuple[float, ...] = (-999.0, -9999.0)


@dataclass(frozen=True)
class MaskedFrameRecord:
    """Intake classification result pairing a frame with its active/masked flag."""

    frame: CoilGaugeFrame
    active: bool
    reject_reason: FrameRejectReason | None = None


@dataclass(frozen=True)
class IntakeBatchResult:
    """Canonically sorted intake output with causal fence and mask counters."""

    canonical_frames: tuple[CoilGaugeFrame, ...]
    records: tuple[MaskedFrameRecord, ...]
    watermark_ms: int
    future_blocked_count: int
    masked_count: int
    active_count: int
    digest: str
