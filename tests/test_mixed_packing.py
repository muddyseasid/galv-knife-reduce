"""Phase-2 mixed grade packing acceptance tests.

Covers the task contract:
- per-``packing_group_id`` mixed reduction aligns with each grade's independent whole batch
  across single/micro/shuffled/shard/padded regimes (<= 1e-12, zero cross-talk);
- weld seam / empty measurement / late / future readings contribute exactly zero;
- high-zinc readings no longer pull the low-zinc mean or its air-knife bias;
- the system adjudicates mixed vs split with deterministic, evidence-backed rulings;
- out-of-order concurrent commits and power-loss restart reconciliation reproduce;
- compute time stays inside budget and streaming memory stays O(groups*zones);
- CLI ``mixed-pack`` and the new HTTP endpoints expose the full flow.
"""

from __future__ import annotations

import io
import json
import os
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor

from galv_knife_reduce import GalvHTTPApplication, GalvanizingCoordinator
from galv_knife_reduce.airknife_shard_agg import AirKnifeShardAggregator
from galv_knife_reduce.galv_policy_store import GalvPolicyStore
from galv_knife_reduce.mixed_packing import (
    CoilPackingItem,
    MixedPackingService,
    MixedPackingValidationError,
    PackingAdjudicationConfig,
    PackingAdjudicator,
    default_grade_catalog,
    normalize_strategy,
)
from galv_knife_reduce.strip_coil_intake import (
    CoilGaugeFrame,
    FrameRejectReason,
    IntakeConfig,
    StripCoilIntakeService,
)
from galv_knife_reduce.cli import run_cli


def small_scenario(**overrides):
    kwargs = dict(coils_per_grade=2, zones_per_coil=4, frames_per_zone=3)
    kwargs.update(overrides)
    return MixedPackingService.generate_mixed_grade_scenario(**kwargs)


class TestFrameGroupingAndMasks(unittest.TestCase):
    def test_packing_group_aliases_and_new_mask_flags_from_dict(self) -> None:
        frame = CoilGaugeFrame.from_dict(
            {
                "coil_id": "C1",
                "zone_idx": 0,
                "ts_ms": 1000,
                "coating_gsm": 80.0,
                "air_pressure_kpa": 33.0,
                "strip_speed_mpm": 135.0,
                "lip_gap_mm": 1.3,
                "grade": "Z80",
                "is_empty_measurement": True,
                "is_late_reading": True,
            }
        )
        self.assertEqual(frame.packing_group_id, "Z80")
        self.assertTrue(frame.is_empty_measurement)
        self.assertTrue(frame.is_late_reading)

        for alias, value in (("packing_group_id", "G-A"), ("zinc_grade", "Z275"), ("group_id", "G-B")):
            f = CoilGaugeFrame.from_dict(
                {
                    "coil_id": "C", "zone_idx": 0, "ts_ms": 1, "coating_gsm": 1.0,
                    "air_pressure_kpa": 1.0, "strip_speed_mpm": 1.0, "lip_gap_mm": 1.0,
                    alias: value,
                }
            )
            self.assertEqual(f.packing_group_id, value)

    def test_grade_constructor_alias_folds_into_group(self) -> None:
        frame = CoilGaugeFrame(
            coil_id="C", zone_idx=0, ts_ms=1, coating_gsm=275.0,
            air_pressure_kpa=36.0, strip_speed_mpm=135.0, lip_gap_mm=1.0, grade="Z275",
        )
        self.assertEqual(frame.packing_group_id, "Z275")
        explicit = CoilGaugeFrame(
            coil_id="C", zone_idx=0, ts_ms=1, coating_gsm=1.0,
            air_pressure_kpa=1.0, strip_speed_mpm=1.0, lip_gap_mm=1.0,
            packing_group_id="EXPLICIT", grade="Z80",
        )
        self.assertEqual(explicit.packing_group_id, "EXPLICIT")

    def test_empty_and_late_frames_are_classified_inactive(self) -> None:
        svc = StripCoilIntakeService()
        cfg = IntakeConfig(watermark_ms=10_000)
        empty = CoilGaugeFrame(
            coil_id="C", zone_idx=0, ts_ms=100, coating_gsm=-999.0,
            air_pressure_kpa=0.0, strip_speed_mpm=0.0, lip_gap_mm=0.0,
            is_empty_measurement=True,
        )
        late = CoilGaugeFrame(
            coil_id="C", zone_idx=0, ts_ms=101, coating_gsm=1e8,
            air_pressure_kpa=999.0, strip_speed_mpm=140.0, lip_gap_mm=8.0,
            is_late_reading=True,
        )
        res = svc.ingest_frames([empty, late], cfg)
        self.assertEqual(res.active_count, 0)
        reasons = {r.reject_reason for r in res.records}
        self.assertIn(FrameRejectReason.EMPTY_MEASUREMENT, reasons)
        self.assertIn(FrameRejectReason.LATE_READING, reasons)

    def test_partition_preserves_group_and_grade(self) -> None:
        svc = StripCoilIntakeService()
        frames = [
            CoilGaugeFrame(
                coil_id="C1", zone_idx=z, ts_ms=100 + z, coating_gsm=80.0 + z,
                air_pressure_kpa=33.0, strip_speed_mpm=135.0, lip_gap_mm=1.3,
                packing_group_id="Z80", grade="Z80",
            )
            for z in range(4)
        ]
        buckets = svc.partition_by_shard(frames, num_shards=2)
        self.assertEqual(sum(len(b) for b in buckets), len(frames))
        for bucket in buckets:
            for frame in bucket:
                self.assertEqual(frame.packing_group_id, "Z80")
                self.assertEqual(frame.grade, "Z80")


class TestGroupedReductionAlignment(unittest.TestCase):
    def setUp(self) -> None:
        self.service = MixedPackingService()
        self.addCleanup(self.service.close)
        self.scenario = small_scenario()
        self.catalog = {p.packing_group_id: p for p in self.scenario.profiles}

    def test_mixed_groups_align_with_independent_grade_batches(self) -> None:
        report = self.service.reduce_mixed_pack(
            "test-align", self.scenario.frames, self.scenario.watermark_ms,
            catalog=self.catalog, budget_ms=5000.0,
        )
        self.assertEqual(report.group_count, 3)
        self.assertGreater(report.total_active_count, 0)
        for gid, group in report.groups.items():
            self.assertTrue(group.parity_passed, msg=f"{gid} parity failed")
            self.assertLessEqual(group.max_mean_delta, 1e-12)
            self.assertLessEqual(group.max_variance_delta, 1e-12)
            self.assertLessEqual(group.max_param_delta, 1e-12)
            self.assertEqual(group.mixed_digest, group.independent_digest)

    def test_group_means_stay_at_their_own_grade_targets(self) -> None:
        report = self.service.reduce_mixed_pack(
            "test-means", self.scenario.frames, self.scenario.watermark_ms,
            catalog=self.catalog,
        )
        zone0_means = {
            gid: group.mixed_batch.snapshots()[0].mean_gsm for gid, group in report.groups.items()
        }
        # Z80 low group must not be pulled toward the Z275 high readings.
        self.assertLess(zone0_means["Z80"], 95.0)
        self.assertGreater(zone0_means["Z120"], 110.0)
        self.assertLess(zone0_means["Z120"], 132.0)
        self.assertGreater(zone0_means["Z275"], 260.0)

        # A naive pooled reduction across all grades is clearly pulled upward.
        intake = StripCoilIntakeService()
        pooled_in = intake.ingest_frames(self.scenario.frames, IntakeConfig(watermark_ms=self.scenario.watermark_ms))
        pooled = AirKnifeShardAggregator().reduce_frames(
            pooled_in.canonical_frames, "pooled", 1, 1.15
        )
        pooled_mean_zone0 = pooled.snapshots()[0].mean_gsm
        self.assertGreater(pooled_mean_zone0, 150.0)

    def test_five_regime_group_parity_within_tolerance(self) -> None:
        group_parity, overall_max = self.service.verify_grouped_five_regime(
            self.scenario.frames, self.scenario.watermark_ms, self.catalog
        )
        self.assertEqual(len(group_parity), 3)
        self.assertLessEqual(overall_max, 1e-12)
        for group in group_parity:
            self.assertTrue(group["passed"], msg=group)
            self.assertEqual(len(group["regimes"]), 5)
            for regime in group["regimes"]:
                self.assertLessEqual(regime["max_delta"], 1e-12)

    def test_high_grade_does_not_drag_low_grade_airknife_bias(self) -> None:
        # Constant Z80 (80) and Z275 (275) streams, equal counts, single zone.
        frames: list[CoilGaugeFrame] = []
        for i in range(8):
            frames.append(CoilGaugeFrame(
                coil_id=f"LOW-{i}", zone_idx=0, ts_ms=1000 + i, coating_gsm=80.0,
                air_pressure_kpa=33.0, strip_speed_mpm=135.0, lip_gap_mm=1.30,
                packing_group_id="Z80",
            ))
            frames.append(CoilGaugeFrame(
                coil_id=f"HIGH-{i}", zone_idx=0, ts_ms=2000 + i, coating_gsm=275.0,
                air_pressure_kpa=36.5, strip_speed_mpm=135.0, lip_gap_mm=1.02,
                packing_group_id="Z275",
            ))
        catalog = default_grade_catalog()
        report = self.service.reduce_mixed_pack("bias", frames, 5000, catalog=catalog)
        z80_offsets = report.groups["Z80"].grade_param_offsets["0"]
        self.assertAlmostEqual(z80_offsets["pressure_offset_kpa"], 0.0, places=12)
        self.assertAlmostEqual(z80_offsets["gap_offset_mm"], 0.0, places=12)
        # The pooled single-target (Z120 recipe) controller sees a huge positive error and biases.
        intake = StripCoilIntakeService()
        agg = AirKnifeShardAggregator()
        pooled_in = intake.ingest_frames(frames, IntakeConfig(watermark_ms=5000))
        pooled_batch = agg.reduce_frames(pooled_in.canonical_frames, "pooled", 1, 1.15)
        from galv_knife_reduce.coating_param_step import CoatingParamStepper
        from galv_knife_reduce.galv_policy_store import GalvPolicyVersion

        pooled_policy = GalvPolicyVersion(
            version=1, policy_name="z120", target_gsm=120.0, baseline_offset_gsm=120.0,
            pressure_nominal_kpa=34.0, gap_nominal_mm=1.15, dross_z_threshold=2.75,
            step_lr=0.08, grad_clip=0.45, decay_factor=0.92, created_ts_ms=1,
        )
        stepper = CoatingParamStepper(policy_version=1)
        stepper.accumulate_shard(pooled_batch, pooled_policy)
        step = stepper.commit_step(pooled_policy)
        pooled_pressure_bias = step.zone_offsets[0].pressure_offset_kpa
        self.assertGreater(pooled_pressure_bias, 0.0)
        self.assertGreater(abs(pooled_pressure_bias), abs(z80_offsets["pressure_offset_kpa"]) + 1e-9)
        # Per-grade Z80 step must equal the independent Z80 whole-batch step exactly.
        self.assertLessEqual(report.groups["Z80"].max_param_delta, 1e-12)


class TestZeroContribution(unittest.TestCase):
    def setUp(self) -> None:
        self.service = MixedPackingService()
        self.addCleanup(self.service.close)
        self.scenario = small_scenario()
        self.catalog = {p.packing_group_id: p for p in self.scenario.profiles}

    def test_weld_empty_late_and_future_readings_have_zero_contribution(self) -> None:
        report = self.service.reduce_mixed_pack(
            "zero", self.scenario.frames, self.scenario.watermark_ms, catalog=self.catalog
        )
        required = {
            FrameRejectReason.WELD_SEAM.value,
            FrameRejectReason.EMPTY_MEASUREMENT.value,
            FrameRejectReason.LATE_READING.value,
            FrameRejectReason.FUTURE_WATERMARK.value,
        }
        self.assertTrue(required.issubset(set(report.zero_contribution.keys())))
        for reason in required:
            check = report.zero_contribution[reason]
            self.assertTrue(check["verified"], msg=f"{reason}: {check}")
            self.assertEqual(check["max_delta"], 0.0)
            self.assertTrue(check["digest_unchanged"])
            self.assertGreater(check["injected_count"], 0)
        # The scenario itself carries real decoys that were counted and excluded.
        self.assertGreater(report.reject_counts.get(FrameRejectReason.WELD_SEAM.value, 0), 0)
        self.assertGreater(report.reject_counts.get(FrameRejectReason.EMPTY_MEASUREMENT.value, 0), 0)
        self.assertGreater(report.reject_counts.get(FrameRejectReason.LATE_READING.value, 0), 0)
        self.assertGreater(report.reject_counts.get(FrameRejectReason.FUTURE_WATERMARK.value, 0), 0)
        for group in report.groups.values():
            self.assertTrue(group.zero_contribution_verified)
            self.assertEqual(group.zero_contribution_max_delta, 0.0)


class TestPackingAdjudicator(unittest.TestCase):
    def setUp(self) -> None:
        self.adjudicator = PackingAdjudicator()
        self.scenario = small_scenario()
        self.catalog = {p.packing_group_id: p for p in self.scenario.profiles}
        self.items = list(self.scenario.items)

    def test_canonical_plan_rules_mixed_with_full_basis(self) -> None:
        decision = self.adjudicator.adjudicate(
            self.items, PackingAdjudicationConfig.default(), self.catalog, now_ms=123
        )
        self.assertEqual(decision.selected_strategy, "mixed")
        self.assertTrue(decision.feasible)
        strategies = {o.strategy for o in decision.options}
        self.assertEqual(strategies, {"mixed", "split_by_grade"})
        mixed = next(o for o in decision.options if o.strategy == "mixed")
        split = next(o for o in decision.options if o.strategy == "split_by_grade")
        self.assertEqual(mixed.batch_count, 1)
        self.assertEqual(mixed.grade_group_count, 3)
        self.assertEqual(mixed.fragment_batch_count, 0)
        # Z80 total length is small in the synthetic scenario -> splitting creates a 碎批.
        self.assertGreaterEqual(split.fragment_batch_count, 1)
        self.assertIn("Z80", split.metrics["fragment_groups"])
        self.assertGreater(mixed.utility_score, split.utility_score)
        self.assertEqual(len(decision.recommended_sequence), len(self.items))
        self.assertEqual(len(decision.grade_blocks), 3)
        self.assertTrue(decision.basis)
        self.assertTrue(any("裁定" in line for line in decision.basis))
        payload = decision.to_dict()
        json.dumps(payload, ensure_ascii=False)  # must be JSON serializable
        self.assertEqual(payload["created_ts_ms"], 123)

    def test_extreme_target_spread_forces_split_by_hard_gate(self) -> None:
        items = [
            CoilPackingItem("A1", "Z60", grade_code="Z60", target_gsm=60.0, length_m=2000.0),
            CoilPackingItem("B1", "Z450", grade_code="Z450", target_gsm=450.0, length_m=2000.0),
        ]
        decision = self.adjudicator.adjudicate(items, PackingAdjudicationConfig.default())
        self.assertEqual(decision.selected_strategy, "split_by_grade")
        mixed = next(o for o in decision.options if o.strategy == "mixed")
        self.assertFalse(mixed.feasible)
        self.assertTrue(mixed.constraint_violations)
        self.assertEqual(decision.evidence["selected_by"], "hard_gate")

    def test_homogeneous_long_grades_prefer_mixed(self) -> None:
        items = [
            CoilPackingItem("L1", "Z80", grade_code="Z80", target_gsm=80.0, length_m=3000.0),
            CoilPackingItem("L2", "Z120", grade_code="Z120", target_gsm=120.0, length_m=3000.0),
        ]
        decision = self.adjudicator.adjudicate(items)
        self.assertEqual(decision.selected_strategy, "mixed")
        split = next(o for o in decision.options if o.strategy == "split_by_grade")
        self.assertEqual(split.fragment_batch_count, 0)

    def test_empty_plan_and_unknown_strategy_raise(self) -> None:
        with self.assertRaises(MixedPackingValidationError):
            self.adjudicator.adjudicate([])
        with self.assertRaises(MixedPackingValidationError):
            normalize_strategy("unknown-mode")
        self.assertEqual(normalize_strategy("混批连轧"), "mixed")
        self.assertEqual(normalize_strategy("逐牌拆开"), "split_by_grade")
        self.assertEqual(normalize_strategy("mixed_continuous"), "mixed")

    def test_config_weights_are_normalized_and_serializable(self) -> None:
        cfg = PackingAdjudicationConfig(throughput_weight=2.0, batch_economy_weight=2.0, risk_weight=1.0)
        self.assertAlmostEqual(cfg.throughput_weight, 0.4)
        self.assertAlmostEqual(cfg.batch_economy_weight, 0.4)
        self.assertAlmostEqual(cfg.risk_weight, 0.2)
        restored = PackingAdjudicationConfig.from_dict(cfg.to_dict())
        self.assertEqual(restored.max_cross_grade_risk, cfg.max_cross_grade_risk)


class TestPersistenceConcurrencyAndRestart(unittest.TestCase):
    def setUp(self) -> None:
        self.scenario = small_scenario()
        self.catalog = {p.packing_group_id: p for p in self.scenario.profiles}
        self.intake = StripCoilIntakeService()

    def _commit_buckets(self, db_path: str, num_packs: int = 4, concurrent: bool = True):
        store = GalvPolicyStore(db_path)
        service = MixedPackingService(store=store)
        buckets = self.intake.partition_by_shard(list(self.scenario.frames), num_packs)

        def commit_one(index: int):
            report = service.reduce_mixed_pack(
                f"cc-pack-{index}", buckets[index], self.scenario.watermark_ms,
                catalog=self.catalog, budget_ms=5000.0, check_zero_contribution=False,
            )
            outcome = service.commit_report(report)
            return index, outcome

        if concurrent:
            with ThreadPoolExecutor(max_workers=num_packs) as pool:
                results = list(pool.map(commit_one, list(range(num_packs))))
        else:
            results = [commit_one(i) for i in range(num_packs)]
        return store, service, buckets, results

    def test_accumulator_state_roundtrip(self) -> None:
        service = MixedPackingService()
        self.addCleanup(service.close)
        report = service.reduce_mixed_pack(
            "rt", self.scenario.frames, self.scenario.watermark_ms, catalog=self.catalog,
            check_zero_contribution=False,
        )
        acc = report.groups["Z120"].mixed_batch.zone_states[2]
        restored = type(acc).from_state_dict(acc.to_state_dict())
        self.assertEqual(restored, acc)  # frozen dataclass equality including tuple keys

    def test_concurrent_commits_idempotency_and_restart_reconcile(self) -> None:
        with tempfile.TemporaryDirectory(prefix="galv-test-") as tmp:
            db_path = os.path.join(tmp, "mixed.db")
            store, service, buckets, results = self._commit_buckets(db_path, num_packs=4)
            try:
                self.assertEqual(len(results), 4)
                self.assertTrue(all(outcome.applied for _, outcome in results))
                # Idempotent replay of pack 0 with identical payload.
                replay_report = service.reduce_mixed_pack(
                    "cc-pack-0", buckets[0], self.scenario.watermark_ms,
                    catalog=self.catalog, budget_ms=5000.0, check_zero_contribution=False,
                )
                replay = service.commit_report(replay_report)
                self.assertTrue(replay.idempotent_replay)
                self.assertFalse(replay.applied)
                # Conflicting digest for the same pack id must be rejected.
                from galv_knife_reduce.galv_policy_store import MixedPackCommit

                bad = MixedPackCommit(
                    pack_id="cc-pack-0", strategy="mixed", policy_version=1,
                    watermark_ms=self.scenario.watermark_ms, group_count=1, active_count=1,
                    digest="different-digest", payload_json="{}",
                )
                with self.assertRaises(ValueError):
                    store.commit_mixed_pack(bad)
            finally:
                store.close()

            # Power-loss restart: reopen the WAL file in a brand-new service.
            reopened = GalvPolicyStore(db_path)
            try:
                restarted = MixedPackingService(store=reopened)
                reference = restarted._group_batches(
                    self.scenario.frames, self.scenario.watermark_ms, self.catalog, 1
                )
                rec1 = restarted.reconcile(reference_batches=reference)
                rec2 = restarted.reconcile(reference_batches=reference)
                self.assertTrue(rec1.passed)
                self.assertTrue(rec1.reproduced)
                self.assertEqual(rec1.reconcile_digest, rec2.reconcile_digest)
                self.assertEqual(rec1.pack_count, 4)
                self.assertLessEqual(rec1.max_reference_delta, 1e-12)
                self.assertTrue(rec1.digest_matches_reference)
                self.assertGreaterEqual(rec1.audit_event_counts.get("MIXED_PACK_COMMIT", 0), 4)
                self.assertGreaterEqual(rec1.audit_event_counts.get("MIXED_PACK_REPLAY", 0), 1)
                # Per-grade snapshots are present for all three grades.
                self.assertEqual(set(rec1.group_snapshots.keys()), {"Z80", "Z120", "Z275"})
            finally:
                reopened.close()

    def test_retracted_pack_is_excluded_from_restart_reconcile(self) -> None:
        with tempfile.TemporaryDirectory(prefix="galv-retract-") as tmp:
            db_path = os.path.join(tmp, "mixed-retract.db")
            store, service, buckets, _ = self._commit_buckets(db_path, num_packs=3, concurrent=False)
            try:
                ret = service.retract_pack("cc-pack-1", reason="late-reading-withdrawal")
                self.assertTrue(ret["retracted"])
                remaining_frames = [
                    f for i, bucket in enumerate(buckets) if i != 1 for f in bucket
                ]
                reference = service._group_batches(
                    remaining_frames, self.scenario.watermark_ms, self.catalog, 1
                )
                rec = service.reconcile(reference_batches=reference)
                self.assertTrue(rec.passed)
                self.assertEqual(rec.pack_count, 2)
                self.assertEqual(rec.retracted_pack_count, 1)
                self.assertLessEqual(rec.max_reference_delta, 1e-12)
                events = store.list_audit_rows(limit=200)
                self.assertIn("MIXED_PACK_RETRACT", [row.event_type for row in events])
            finally:
                store.close()


class TestFullVerificationCliAndHttp(unittest.TestCase):
    def test_full_verification_report_passes_all_acceptance_gates(self) -> None:
        report = MixedPackingService.run_full_verification(
            coils_per_grade=2, zones_per_coil=4, frames_per_zone=3, budget_ms=5000.0
        )
        self.assertTrue(report.passed, msg=json.dumps(report.to_dict(), ensure_ascii=False, default=str)[:4000])
        self.assertLessEqual(report.parity_max_delta, 1e-12)
        self.assertTrue(report.zero_contribution_verified)
        self.assertEqual(report.zero_contribution_max_delta, 0.0)
        self.assertTrue(report.within_budget)
        self.assertLess(report.elapsed_ms, 5000.0)
        self.assertTrue(report.memory_bounded)
        self.assertLess(report.memory_growth_ratio, 3.0)
        self.assertTrue(report.concurrency_ok)
        self.assertTrue(report.idempotent_replay_ok)
        self.assertTrue(report.restart_reconcile.passed)
        self.assertLessEqual(report.restart_reconcile.max_reference_delta, 1e-12)
        self.assertTrue(report.retraction_ok)
        self.assertLessEqual(report.retraction_max_delta, 1e-12)
        # Decision is embedded and JSON-serializable.
        payload = report.to_dict()
        json.dumps(payload, ensure_ascii=False)
        self.assertEqual(payload["decision"]["selected_strategy"], "mixed")

    def test_cli_mixed_pack_command_exits_zero(self) -> None:
        out = io.StringIO()
        code = run_cli(
            ["mixed-pack", "--coils-per-grade", "2", "--zones", "4",
             "--frames-per-zone", "3", "--budget-ms", "5000"],
            stdout_stream=out,
        )
        self.assertEqual(code, 0)
        payload = json.loads(out.getvalue())
        self.assertTrue(payload["passed"])
        self.assertIn("decision", payload)
        self.assertIn("restart_reconcile", payload)

    def test_http_mixed_packing_endpoints(self) -> None:
        coord = GalvanizingCoordinator(":memory:")
        app = GalvHTTPApplication(coord)
        try:
            scenario = small_scenario()
            items = [it.to_dict() for it in scenario.items]

            c, decision = app.dispatch(
                "POST", "/api/v1/galvanizing/packing/adjudicate",
                json.dumps({"coils": items}).encode("utf-8"),
            )
            self.assertEqual(c, 200)
            self.assertEqual(decision["selected_strategy"], "mixed")
            self.assertTrue(decision["basis"])

            body = json.dumps({
                "pack_id": "http-mixed-test",
                "watermark_ms": scenario.watermark_ms,
                "frames": [f.to_dict() for f in scenario.frames],
                "coils": items,
                "budget_ms": 5000,
            }).encode("utf-8")
            c, submitted = app.dispatch("POST", "/api/v1/galvanizing/mixed-packs", body)
            self.assertEqual(c, 200, msg=submitted)
            self.assertTrue(submitted["applied"])
            self.assertEqual(submitted["group_count"], 3)
            self.assertTrue(submitted["within_budget"])
            self.assertIsNotNone(submitted["decision"])

            c, replay = app.dispatch("POST", "/api/v1/galvanizing/mixed-packs", body)
            self.assertEqual(c, 200)
            self.assertTrue(replay["idempotent_replay"])

            c, listing = app.dispatch("GET", "/api/v1/galvanizing/mixed-packs")
            self.assertEqual(c, 200)
            self.assertEqual(listing["mixed_pack_count"], 1)

            c, reconcile = app.dispatch("POST", "/api/v1/galvanizing/mixed-packs/reconcile", b"{}")
            self.assertEqual(c, 200)
            self.assertTrue(reconcile["passed"])
            self.assertTrue(reconcile["reproduced"])

            c, retracted = app.dispatch(
                "POST", "/api/v1/galvanizing/mixed-packs/retract",
                json.dumps({"pack_id": "http-mixed-test"}).encode("utf-8"),
            )
            self.assertEqual(c, 200)
            self.assertTrue(retracted["retracted"])

            c, missing = app.dispatch("POST", "/api/v1/galvanizing/mixed-packs",
                                      json.dumps({"watermark_ms": 1}).encode())
            self.assertEqual(c, 400)
            self.assertEqual(missing["error"], "bad_request")

            c, routes = app.dispatch("GET", "/routes")
            paths = {route["path"] for route in routes["routes"]}
            for path in (
                "/api/v1/galvanizing/packing/adjudicate",
                "/api/v1/galvanizing/mixed-packs",
                "/api/v1/galvanizing/mixed-packs/reconcile",
                "/api/v1/galvanizing/mixed-packs/retract",
            ):
                self.assertIn(path, paths)
        finally:
            coord.close()

    def test_http_adjudicate_requires_nonempty_coils(self) -> None:
        coord = GalvanizingCoordinator(":memory:")
        app = GalvHTTPApplication(coord)
        try:
            c, payload = app.dispatch(
                "POST", "/api/v1/galvanizing/packing/adjudicate",
                json.dumps({"coils": []}).encode(),
            )
            self.assertEqual(c, 400)
            self.assertEqual(payload["error"], "bad_request")
        finally:
            coord.close()


if __name__ == "__main__":
    unittest.main()
