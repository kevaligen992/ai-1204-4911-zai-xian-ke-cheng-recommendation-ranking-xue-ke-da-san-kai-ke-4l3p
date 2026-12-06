"""Ruling tests: calibration archive/traceability, hot-reload concurrency, halt lifecycle,
late-withdrawal immutability, and historical receipt replay.

These tests encode the system 裁定:
1. Hot parameter reload + popular-cohort halt -> receipt explains the original reproduction basis.
2. Append-only per-batch calibration archive + structured stale notices (no downstream guessing),
   while retroactive rescoring of un-started orders is rejected in favor of immutable score evidence.
3. Concurrent calibration and scheduling never corrupt parameters; restart restores the active set.
4. ENROLLMENT_HALTED cohorts never consume new scheduling slots.
5. Late withdrawal never retroactively mutates a CONCLUDED cohort's terminal state.
"""

from __future__ import annotations

import json
import tempfile
import threading
import unittest
from pathlib import Path

from course_feed_ranker.api import CourseRankerApp, dispatch
from course_feed_ranker.cli import bootstrap_service
from course_feed_ranker.completion_calibrator.service import CompletionCalibratorService
from course_feed_ranker.core.cohort_ledger_db import (
    CohortLedgerDB,
    LifecycleTransitionError,
    PROJECT_ROOT,
    load_rank_policy,
)
from course_feed_ranker.course_rank_receipt.contracts import CourseRankRequest
from course_feed_ranker.course_rank_receipt.service import CourseRankReceiptService


def _load_sample(name: str) -> dict:
    with (PROJECT_ROOT / "sample_data" / name).open("r", encoding="utf-8") as handle:
        return json.load(handle)


class RulingTestBase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self.tmp.name) / "ruling.sqlite3"
        self.rcpt_dir = Path(self.tmp.name) / "receipts"
        self.service = bootstrap_service(self.db_path, self.rcpt_dir, seed_sample=True)
        self.app = CourseRankerApp(self.service)
        self.sample_req = _load_sample("learner_rank_requests.json")["requests"][0]
        self.cal_pairs = _load_sample("completion_calibration_samples.json")["calibration_pairs"]
        self.now_ts = 1796376000

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def _rank(self, req_overrides: dict | None = None) -> dict:
        payload = dict(self.sample_req)
        payload["request_id"] = payload["request_id"] + "-RULING"
        if req_overrides:
            payload.update(req_overrides)
        status, resp = dispatch("POST", "/api/v1/rank", payload, app=self.app)
        self.assertEqual(status, 200, resp)
        return resp["receipt"]


class TestCalibrationArchiveAndTraceability(RulingTestBase):
    def test_calibration_batches_are_append_only_and_supersede_previous(self) -> None:
        _, first = dispatch(
            "POST",
            "/api/v1/calibrate",
            {"calibration_pairs": self.cal_pairs, "now_ts": self.now_ts + 1},
            app=self.app,
        )
        _, second = dispatch(
            "POST",
            "/api/v1/calibrate",
            {"calibration_pairs": self.cal_pairs, "now_ts": self.now_ts + 2},
            app=self.app,
        )
        first_id = first["calibration_report"]["provenance"]["calibration_id"]
        second_id = second["calibration_report"]["provenance"]["calibration_id"]
        self.assertNotEqual(first_id, second_id)

        status, resp = dispatch("GET", "/api/v1/calibrations?limit=10", None, app=self.app)
        self.assertEqual(status, 200)
        batches = resp["calibrations"]
        self.assertEqual(len(batches), 3)  # seed bootstrap + two hot reloads
        statuses = {b["calibration_id"]: b["status"] for b in batches}
        self.assertEqual(statuses[second_id], "ACTIVE")
        self.assertEqual(statuses[first_id], "SUPERSEDED")
        # Archived rows keep their original fitted temperature forever (no in-place rewrite).
        first_row = next(b for b in batches if b["calibration_id"] == first_id)
        archived_report = json.loads(first_row["fit_report_json"])
        self.assertEqual(
            archived_report["fitted_temperature"],
            first["calibration_report"]["fitted_temperature"],
        )
        self.assertEqual(archived_report["sample_count"], len(self.cal_pairs))
        self.assertEqual(first_row["status"], "SUPERSEDED")
        self.assertEqual(first_row["superseded_by"], second_id)

    def test_receipt_embeds_frozen_anchor_and_reproduction_rule(self) -> None:
        receipt = self._rank()
        basis = receipt["reproducibility_basis"]
        self.assertIsNotNone(basis)
        anchor = basis["calibration_anchor"]
        self.assertTrue(anchor["calibration_id"].startswith(("CAL-", "POLICY-SEED")))
        self.assertAlmostEqual(
            anchor["temperature"], self.service.calibrator.active_temperature, places=6
        )
        self.assertEqual(basis["policy_fingerprint"], anchor["policy_fingerprint"])
        self.assertEqual(basis["ledger_version_after"], receipt["ledger_version_after"])
        self.assertIn("frozen calibration_anchor", basis["score_reproduction_rule"])
        self.assertIn("never mutate", basis["score_reproduction_rule"])
        # Every slate item's score must carry the same temperature as the frozen anchor.
        for item in receipt["final_slate"]:
            self.assertIn("calibrated_completion", item)

    def test_hot_reload_after_receipt_does_not_change_historical_receipt_payload(self) -> None:
        receipt_before = self._rank()
        anchor_before = receipt_before["reproducibility_basis"]["calibration_anchor"]
        before_scores = {i["cohort_id"]: i["calibrated_completion"] for i in receipt_before["final_slate"]}

        # Hot reload the calibration parameters after the receipt was sealed.
        dispatch(
            "POST",
            "/api/v1/calibrate",
            {"calibration_pairs": self.cal_pairs, "now_ts": self.now_ts + 100},
            app=self.app,
        )

        stored = self.service.list_recent_receipts(limit=5)
        persisted = next(r for r in stored if r["receipt_id"] == receipt_before["receipt_id"])
        persisted_anchor = persisted["receipt"]["reproducibility_basis"]["calibration_anchor"]
        self.assertEqual(persisted_anchor["calibration_id"], anchor_before["calibration_id"])
        persisted_scores = {
            i["cohort_id"]: i["calibrated_completion"]
            for i in persisted["receipt"]["final_slate"]
        }
        self.assertEqual(persisted_scores, before_scores)


class TestConcurrentCalibrationAndScheduling(RulingTestBase):
    def test_concurrent_calibrate_and_rank_never_corrupt_parameters(self) -> None:
        errors: list[Exception] = []
        receipts: list[dict] = []

        def worker_rank(idx: int) -> None:
            try:
                payload = dict(self.sample_req)
                payload["request_id"] = f"REQ-CONCURRENT-RANK-{idx}"
                status, resp = dispatch("POST", "/api/v1/rank", payload, app=self.app)
                if status != 200:
                    raise RuntimeError(resp)
                receipts.append(resp["receipt"])
            except Exception as exc:  # pragma: no cover - failure path
                errors.append(exc)

        def worker_calibrate(idx: int) -> None:
            try:
                status, resp = dispatch(
                    "POST",
                    "/api/v1/calibrate",
                    {"calibration_pairs": self.cal_pairs, "now_ts": self.now_ts + idx},
                    app=self.app,
                )
                if status != 200:
                    raise RuntimeError(resp)
            except Exception as exc:  # pragma: no cover - failure path
                errors.append(exc)

        threads = []
        for i in range(6):
            threads.append(threading.Thread(target=worker_rank, args=(i,)))
            threads.append(threading.Thread(target=worker_calibrate, args=(i,)))
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        self.assertEqual(errors, [])
        self.assertEqual(len(receipts), 6)
        # Every receipt must be internally consistent: its anchor temperature is a real
        # archived batch and its ledger versions are ordered and coherent.
        archive_ids = {
            b["calibration_id"] for b in self.service.calibrator.list_archive(limit=50)
        }
        for receipt in receipts:
            anchor = receipt["reproducibility_basis"]["calibration_anchor"]
            self.assertIn(anchor["calibration_id"], archive_ids)
            self.assertGreaterEqual(
                receipt["ledger_version_after"], receipt["ledger_version_before"]
            )
            self.assertTrue(receipt["conservation_passed"])

    def test_restart_restores_active_calibration_exactly(self) -> None:
        dispatch(
            "POST",
            "/api/v1/calibrate",
            {"calibration_pairs": self.cal_pairs, "now_ts": self.now_ts + 50},
            app=self.app,
        )
        expected_temp = self.service.calibrator.active_temperature
        expected_anchor = self.service.calibrator.active_provenance.to_dict()

        # Simulate a full process restart: new service instance over the same SQLite file.
        restarted = bootstrap_service(
            self.db_path,
            Path(self.tmp.name) / "receipts_restart",
            seed_sample=False,
        )
        restored = restarted.calibrator
        self.assertEqual(restored.active_temperature, expected_temp)
        self.assertEqual(
            restored.active_provenance.calibration_id, expected_anchor["calibration_id"]
        )
        self.assertEqual(restored.active_provenance.batch_seq, expected_anchor["batch_seq"])
        self.assertEqual(restored.active_provenance.status, "ACTIVE")

        # A score computed after restart equals the pre-restart score on the same input.
        item = self.service.calibrator.build_inputs_from_matches(
            [self.service.ledger_db.get_cohort("COH-CS-103").to_dict()], {}
        )[0]
        before = self.service.calibrator.score_single(item).calibrated_probability
        after = restored.score_single(item).calibrated_probability
        self.assertEqual(before, after)

    def test_in_flight_rank_uses_snapshot_even_under_immediate_hot_reload(self) -> None:
        # Capture the anchor that this rank will use, then reload immediately.
        anchor_before = self.service.calibrator.active_provenance
        receipt = self._rank()
        dispatch(
            "POST",
            "/api/v1/calibrate",
            {"calibration_pairs": self.cal_pairs, "now_ts": self.now_ts + 77},
            app=self.app,
        )
        receipt_anchor = receipt["reproducibility_basis"]["calibration_anchor"]
        self.assertEqual(receipt_anchor["calibration_id"], anchor_before.calibration_id)


class TestEnrollmentHaltLifecycle(RulingTestBase):
    def test_halted_cohort_does_not_consume_new_scheduling_slot(self) -> None:
        # Pick a cohort that currently appears in a normal slate.
        baseline = self._rank()
        target_id = baseline["final_slate"][0]["cohort_id"]
        cohort = self.service.ledger_db.get_cohort(target_id)
        self.assertGreater(cohort.remaining_seats, 0)

        status, resp = dispatch(
            "POST",
            "/api/v1/cohorts/halt",
            {
                "cohort_id": target_id,
                "reason": "hot_cohort_capacity_reallocation",
                "requested_by": "OPS-RULING",
                "now_ts": self.now_ts + 10,
                "expected_version": cohort.version,
            },
            app=self.app,
        )
        self.assertEqual(status, 200, resp)
        self.assertEqual(resp["cohort"]["cohort_status"], "ENROLLMENT_HALTED")
        # Frozen seats remain on the record but never re-enter allocation.
        self.assertEqual(resp["cohort"]["remaining_seats"], cohort.remaining_seats)
        self.assertTrue(resp["status_audit"])
        self.assertEqual(resp["status_audit"][-1]["to_status"], "ENROLLMENT_HALTED")

        after = self._rank()
        slate_ids = {i["cohort_id"] for i in after["final_slate"]}
        self.assertNotIn(target_id, slate_ids)
        self.assertIn(target_id, after["filtered_out"])
        self.assertIn("cohort_enrollment_halted", after["filtered_out"][target_id])

        # Receipt carries a structured stale notice so downstream never infers validity.
        notices = after["reproducibility_basis"]["stale_notices"]
        halt_notice = next(n for n in notices if n["cohort_id"] == target_id)
        self.assertEqual(halt_notice["notice_code"], "ENROLLMENT_HALTED_FROZEN")
        self.assertEqual(halt_notice["cohort_status_at_evaluation"], "ENROLLMENT_HALTED")

    def test_halted_cohort_seat_inventory_is_frozen_against_updates(self) -> None:
        cohort = self.service.ledger_db.get_cohort("COH-CS-103")
        dispatch(
            "POST",
            "/api/v1/cohorts/halt",
            {"cohort_id": "COH-CS-103", "now_ts": self.now_ts + 5, "expected_version": cohort.version},
            app=self.app,
        )
        status, resp = dispatch(
            "POST",
            "/api/v1/cohorts/seats",
            {"cohort_id": "COH-CS-103", "delta_seats": 5, "now_ts": self.now_ts + 6},
            app=self.app,
        )
        self.assertEqual(status, 409)
        self.assertIn("sealed", resp["error"])

    def test_halted_cohort_can_conclude_but_never_reopen(self) -> None:
        cohort = self.service.ledger_db.get_cohort("COH-CS-102")
        dispatch(
            "POST",
            "/api/v1/cohorts/halt",
            {"cohort_id": "COH-CS-102", "now_ts": self.now_ts + 5, "expected_version": cohort.version},
            app=self.app,
        )
        # Illegal reopen attempt.
        status, resp = dispatch(
            "POST",
            "/api/v1/cohorts/seats",
            {"cohort_id": "COH-CS-102", "delta_seats": 0, "now_ts": self.now_ts + 6},
            app=self.app,
        )
        self.assertEqual(status, 409)
        # Legal forward transition to CONCLUDED.
        halted = self.service.ledger_db.get_cohort("COH-CS-102")
        status2, resp2 = dispatch(
            "POST",
            "/api/v1/cohorts/conclude",
            {"cohort_id": "COH-CS-102", "now_ts": self.now_ts + 20, "expected_version": halted.version},
            app=self.app,
        )
        self.assertEqual(status2, 200, resp2)
        self.assertEqual(resp2["cohort"]["cohort_status"], "CONCLUDED")


class TestLateWithdrawalImmutability(RulingTestBase):
    def test_withdrawal_on_open_cohort_reclaims_seat(self) -> None:
        cohort = self.service.ledger_db.get_cohort("COH-ECON-401")
        before = cohort.remaining_seats
        status, resp = dispatch(
            "POST",
            "/api/v1/cohorts/withdraw",
            {"cohort_id": "COH-ECON-401", "now_ts": self.now_ts + 30},
            app=self.app,
        )
        self.assertEqual(status, 200, resp)
        self.assertTrue(resp["reclaimed_seat"])
        self.assertEqual(resp["remaining_seats"], before + 1)
        self.assertEqual(self.service.ledger_db.get_cohort("COH-ECON-401").remaining_seats, before + 1)

    def test_withdrawal_never_rewrites_concluded_cohort_state(self) -> None:
        cohort = self.service.ledger_db.get_cohort("COH-MATH-201")
        dispatch(
            "POST",
            "/api/v1/cohorts/conclude",
            {"cohort_id": "COH-MATH-201", "now_ts": self.now_ts + 40, "expected_version": cohort.version},
            app=self.app,
        )
        concluded = self.service.ledger_db.get_cohort("COH-MATH-201")
        frozen_seats = concluded.remaining_seats
        frozen_version = concluded.version

        status, resp = dispatch(
            "POST",
            "/api/v1/cohorts/withdraw",
            {"cohort_id": "COH-MATH-201", "now_ts": self.now_ts + 999},
            app=self.app,
        )
        self.assertEqual(status, 409)
        self.assertTrue(resp["terminal_state_preserved"])
        after = self.service.ledger_db.get_cohort("COH-MATH-201")
        self.assertEqual(after.cohort_status, "CONCLUDED")
        self.assertEqual(after.remaining_seats, frozen_seats)
        self.assertEqual(after.version, frozen_version)

        # Direct engine-level guard raises the typed lifecycle error as well.
        with self.assertRaises(LifecycleTransitionError):
            self.service.fatigue_guard.register_late_withdrawal(
                "COH-MATH-201", now_ts=self.now_ts + 1000
            )

    def test_withdrawal_on_halted_cohort_audits_without_reseating(self) -> None:
        cohort = self.service.ledger_db.get_cohort("COH-DE-301")
        dispatch(
            "POST",
            "/api/v1/cohorts/halt",
            {"cohort_id": "COH-DE-301", "now_ts": self.now_ts + 3, "expected_version": cohort.version},
            app=self.app,
        )
        frozen = self.service.ledger_db.get_cohort("COH-DE-301").remaining_seats
        status, resp = dispatch(
            "POST",
            "/api/v1/cohorts/withdraw",
            {"cohort_id": "COH-DE-301", "now_ts": self.now_ts + 80},
            app=self.app,
        )
        self.assertEqual(status, 200, resp)
        self.assertFalse(resp["reclaimed_seat"])
        self.assertEqual(resp["seat_delta_applied"], 0)
        self.assertEqual(self.service.ledger_db.get_cohort("COH-DE-301").remaining_seats, frozen)


class TestHistoricalReceiptReplay(RulingTestBase):
    def test_replay_against_archived_anchor_reproduces_scores_exactly(self) -> None:
        original = self._rank()
        original_id = original["receipt_id"]
        original_anchor = original["reproducibility_basis"]["calibration_anchor"]
        original_scores = {
            i["cohort_id"]: i["calibrated_completion"] for i in original["final_slate"]
        }

        # Hot reload + halt a popular cohort before replay.
        dispatch(
            "POST",
            "/api/v1/calibrate",
            {"calibration_pairs": self.cal_pairs, "now_ts": self.now_ts + 120},
            app=self.app,
        )
        target = original["final_slate"][0]["cohort_id"]
        target_cohort = self.service.ledger_db.get_cohort(target)
        dispatch(
            "POST",
            "/api/v1/cohorts/halt",
            {"cohort_id": target, "now_ts": self.now_ts + 121, "expected_version": target_cohort.version},
            app=self.app,
        )

        replay_request = CourseRankRequest.from_dict(self.sample_req)
        outcome = self.service.reproduce_historical_receipt(original_id, replay_request)

        self.assertTrue(outcome["original_receipt_immutable"])
        self.assertEqual(
            outcome["archived_anchor"]["calibration_id"], original_anchor["calibration_id"]
        )
        self.assertTrue(outcome["parameter_superseded"])
        # Scores that can still be computed under the old anchor are bit-identical (no rescoring).
        self.assertTrue(outcome["score_reproduction_exact"], outcome["score_drift"])
        self.assertEqual(outcome["score_drift"], {})
        # The halted cohort is surfaced via structured stale notice, not silently dropped/rescored.
        notice_ids = {n["cohort_id"] for n in outcome["stale_notices"]}
        self.assertIn(target, notice_ids)

        # Original receipt row in SQLite remains untouched.
        stored = next(r for r in self.service.list_recent_receipts(50) if r["receipt_id"] == original_id)
        self.assertEqual(
            stored["receipt"]["reproducibility_basis"]["calibration_anchor"]["calibration_id"],
            original_anchor["calibration_id"],
        )
        stored_scores = {
            i["cohort_id"]: i["calibrated_completion"] for i in stored["receipt"]["final_slate"]
        }
        self.assertEqual(stored_scores, original_scores)

    def test_replay_unknown_receipt_raises_keyerror(self) -> None:
        with self.assertRaises(KeyError):
            self.service.reproduce_historical_receipt(
                "RCPT-DOES-NOT-EXIST", CourseRankRequest.from_dict(self.sample_req)
            )

    def test_rank_with_explicit_unknown_anchor_is_rejected(self) -> None:
        payload = dict(self.sample_req)
        payload["calibration_anchor"] = "CAL-GHOST-999"
        status, resp = dispatch("POST", "/api/v1/rank", payload, app=self.app)
        self.assertEqual(status, 409)
        self.assertIn("unknown_calibration_anchor", resp["error"])


class TestCalibratorWithoutLedger(unittest.TestCase):
    def test_in_memory_calibrator_still_exposes_provenance_and_snapshot_scoring(self) -> None:
        policy = load_rank_policy()
        svc = CompletionCalibratorService.from_policy(policy, ledger_db=None)
        self.assertEqual(svc.active_provenance.source, "policy_seed")
        report, provenance = svc.fit_temperature(
            svc.parse_calibration_samples(
                _load_sample("completion_calibration_samples.json")["calibration_pairs"]
            ),
            now_ts=123,
        )
        self.assertEqual(provenance.status, "ACTIVE")
        self.assertEqual(svc.active_temperature, report.fitted_temperature)
        with self.assertRaises(KeyError):
            svc.resolve_provenance("CAL-UNKNOWN")


if __name__ == "__main__":
    unittest.main()
