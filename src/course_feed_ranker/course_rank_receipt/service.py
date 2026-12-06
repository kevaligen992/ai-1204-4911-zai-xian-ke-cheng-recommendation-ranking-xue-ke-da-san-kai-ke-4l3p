"""End-to-end course ranking orchestrator, conservation reconciliation, and receipt service."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Iterable

from course_feed_ranker.cohort_slot_optimizer.service import CohortSlotOptimizerService
from course_feed_ranker.completion_calibrator.service import (
    CompletionCalibratorService,
    compute_policy_fingerprint,
)
from course_feed_ranker.core.cohort_ledger_db import (
    COHORT_STATUS_HALTED,
    CohortLedgerDB,
)
from course_feed_ranker.course_rank_receipt.contracts import (
    CourseRankReceipt,
    CourseRankRequest,
    ReproducibilityBasis,
    StaleContextNotice,
)
from course_feed_ranker.course_rank_receipt.reconciliation_audit import (
    build_conservation_audit,
    export_receipt_json_atomic,
    make_receipt_id,
)
from course_feed_ranker.enrollment_clock_decay.service import EnrollmentClockDecayService
from course_feed_ranker.instructor_fatigue_guard.service import InstructorFatigueGuardService
from course_feed_ranker.learner_skill_matcher.contracts import CourseSkillRequirement
from course_feed_ranker.learner_skill_matcher.service import LearnerSkillMatcherService
from course_feed_ranker.subject_diversity_cap.service import SubjectDiversityCapService

# Ruling: receipts carry an explicit rule so downstream never has to infer reproduction semantics.
SCORE_REPRODUCTION_RULE = (
    "Scores are computed once against the frozen calibration_anchor captured in this receipt. "
    "Later hot-reloaded parameters and ENROLLMENT_HALTED status changes never mutate this result; "
    "re-running the same request with its anchor reproduces the identical per-cohort scores, while "
    "any cohort no longer allocatable is reported in reproducibility_basis.stale_notices without "
    "rewriting the original recommendation score evidence."
)


class CourseRankReceiptService:
    """Orchestrates M1..M6, verifies conservation, updates exposure ledger, and writes atomic receipts."""

    def __init__(
        self,
        ledger_db: CohortLedgerDB,
        policy: dict[str, Any],
        receipt_dir: str | Path,
        calibrator: CompletionCalibratorService | None = None,
    ) -> None:
        self.ledger_db = ledger_db
        self.policy = policy
        self.receipt_dir = Path(receipt_dir)
        self.skill_matcher = LearnerSkillMatcherService.from_policy(policy)
        self.calibrator = calibrator or CompletionCalibratorService.from_policy(
            policy, ledger_db=ledger_db
        )
        self.clock_decay = EnrollmentClockDecayService.from_policy(policy, ledger_db=ledger_db)
        self.fatigue_guard = InstructorFatigueGuardService.from_policy(policy, ledger_db=ledger_db)
        self.slot_optimizer = CohortSlotOptimizerService.from_policy(policy, ledger_db=ledger_db)
        self.diversity_cap = SubjectDiversityCapService.from_policy(policy)

    def calibrate_from_pairs(
        self,
        raw_pairs: Iterable[dict[str, Any]],
        now_ts: int | None = None,
    ) -> dict[str, Any]:
        samples = self.calibrator.parse_calibration_samples(raw_pairs)
        report, provenance = self.calibrator.fit_temperature(samples, now_ts=now_ts)
        return {**report.to_dict(), "provenance": provenance.to_dict()}

    def _build_stale_notices(
        self,
        cohorts: list,
        availability_map: dict[str, Any],
        window_results: dict[str, Any],
    ) -> tuple[StaleContextNotice, ...]:
        notices: list[StaleContextNotice] = []
        for cohort in cohorts:
            avail = availability_map.get(cohort.cohort_id)
            status_upper = cohort.cohort_status.upper()
            emitted_codes: set[str] = set()
            if status_upper == COHORT_STATUS_HALTED:
                notices.append(
                    StaleContextNotice(
                        cohort_id=cohort.cohort_id,
                        notice_code="ENROLLMENT_HALTED_FROZEN",
                        detail=(
                            "Popular cohort enrollment was halted after this query context was built; "
                            "remaining seats are frozen and the cohort consumes no new scheduling slot. "
                            "The archived recommendation score remains evidence and is not rescored."
                        ),
                        cohort_status_at_evaluation=cohort.cohort_status,
                        cohort_version_at_evaluation=cohort.version,
                    )
                )
                emitted_codes.add("ENROLLMENT_HALTED_FROZEN")

            win = window_results.get(cohort.cohort_id)
            if win is not None and not win.is_open:
                notices.append(
                    StaleContextNotice(
                        cohort_id=cohort.cohort_id,
                        notice_code="ENROLLMENT_WINDOW_CLOSED",
                        detail=(
                            f"Enrollment window state is {win.window_state} at evaluation time; "
                            "the cohort cannot take a new slot while its archived score stays intact."
                        ),
                        cohort_status_at_evaluation=cohort.cohort_status,
                        cohort_version_at_evaluation=cohort.version,
                    )
                )
                emitted_codes.add("ENROLLMENT_WINDOW_CLOSED")

            if (
                avail is not None
                and not avail.eligible
                and "ENROLLMENT_HALTED_FROZEN" not in emitted_codes
                and "ENROLLMENT_WINDOW_CLOSED" not in emitted_codes
            ):
                notices.append(
                    StaleContextNotice(
                        cohort_id=cohort.cohort_id,
                        notice_code="AVAILABILITY_BLOCKED",
                        detail=(
                            f"Cohort blocked at evaluation: {avail.block_reason}. "
                            "Block does not rewrite prior score evidence."
                        ),
                        cohort_status_at_evaluation=cohort.cohort_status,
                        cohort_version_at_evaluation=cohort.version,
                    )
                )
        return tuple(notices)

    def execute_ranking_request(
        self,
        request: CourseRankRequest,
        record_exposures: bool = True,
    ) -> CourseRankReceipt:
        ledger_ver_before = self.ledger_db.get_ledger_version()
        candidate_ids = list(request.candidate_cohort_ids) if request.candidate_cohort_ids else None
        cohorts = self.ledger_db.list_cohorts(candidate_ids)

        # Freeze the calibration parameter set for the whole request: a concurrent hot reload
        # after this point cannot change any score computed below (snapshot, not live read).
        calibration_provenance = self.calibrator.resolve_provenance(request.calibration_anchor)

        # M1: Causal point-in-time learner profile & SNIPS subject affinity
        skill_events = self.skill_matcher.parse_skill_events(request.skill_events)
        interaction_logs = self.skill_matcher.parse_interaction_logs(request.interaction_logs)
        profile = self.skill_matcher.build_profile(
            learner_id=request.learner_id,
            request_ts=request.request_ts,
            skill_events=skill_events,
            interaction_logs=interaction_logs,
        )
        requirements = [
            CourseSkillRequirement(
                cohort_id=c.cohort_id,
                course_id=c.course_id,
                subject=c.subject,
                prerequisites=c.prerequisites,
                course_hours=c.course_hours,
                weekly_hours_required=c.weekly_hours_required,
            )
            for c in cohorts
        ]
        skill_matches = self.skill_matcher.match_candidates(
            profile=profile,
            requirements=requirements,
            preferred_subjects=request.preferred_subjects,
            weekly_available_hours=request.weekly_available_hours,
        )

        # M2: Numerically stable completion rate fusion against the FROZEN anchor temperature
        score_inputs = self.calibrator.build_inputs_from_matches(
            cohort_rows=[c.to_dict() for c in cohorts],
            skill_matches=skill_matches,
        )
        completion_preds, scoring_anchor = self.calibrator.score_batch_map(
            score_inputs, provenance=calibration_provenance
        )

        # M3: Half-open [open, close) enrollment window & countdown urgency (persisted in SQLite WAL)
        window_specs = self.clock_decay.specs_from_records(cohorts)
        window_results = self.clock_decay.evaluate_and_persist(
            request_id=request.request_id,
            specs=window_specs,
            now_ts=request.request_ts,
        )

        # M5: Instructor rolling exposure fatigue & full/halted cohort gating (SQLite WAL)
        availability_map, _ = self.fatigue_guard.assess_cohorts(
            learner_id=request.learner_id,
            cohorts=cohorts,
            now_ts=request.request_ts,
        )

        # M6: Hamilton largest-remainder newcomer/established slot conservation (SQLite WAL).
        # ENROLLMENT_HALTED cohorts are ineligible here, so they never occupy a new slot.
        allocation_plan = self.slot_optimizer.build_and_solve_plan(
            request_id=request.request_id,
            learner_id=request.learner_id,
            requested_slots=request.requested_slots,
            now_ts=request.request_ts,
            cohorts=cohorts,
            skill_matches=skill_matches,
            completion_preds=completion_preds,
            window_results=window_results,
            availability_map=availability_map,
        )

        # M4: Sliding-window subject diversity cap & safe ranking evaluation
        diversity_outcome = self.diversity_cap.rerank(
            candidates=allocation_plan.selected_candidates,
            target_size=request.requested_slots,
            positive_cohort_ids=request.positive_cohort_ids,
        )

        # M7: Cross-module reconciliation audit, exposure ledger update, atomic JSON receipt
        checks, conservation_passed = build_conservation_audit(
            allocation_plan=allocation_plan,
            diversity_outcome=diversity_outcome,
            window_results=window_results,
            availability_map=availability_map,
            completion_preds=completion_preds,
        )

        exposures_recorded = 0
        if record_exposures and diversity_outcome.slate:
            exposed_pairs = [
                (item.cohort_id, item.instructor_id) for item in diversity_outcome.slate
            ]
            ledger_ver_after = self.fatigue_guard.record_slate_exposures(
                learner_id=request.learner_id,
                request_id=request.request_id,
                exposed_items=exposed_pairs,
                now_ts=request.request_ts,
            )
            exposures_recorded = len(exposed_pairs)
        else:
            ledger_ver_after = self.ledger_db.get_ledger_version()

        receipt_id = make_receipt_id(
            request_id=request.request_id,
            learner_id=request.learner_id,
            evaluated_ts=request.request_ts,
            ledger_ver=ledger_ver_after,
        )
        ood_abstained_count = sum(1 for pred in completion_preds.values() if pred.abstained)
        future_leak_count = len(profile.leaked_future_events) + profile.leaked_future_logs_dropped

        stale_notices = self._build_stale_notices(cohorts, availability_map, window_results)
        reproducibility_basis = ReproducibilityBasis(
            calibration_anchor=scoring_anchor.to_dict(),
            policy_version=str(self.policy.get("policy_version", "unknown")),
            policy_fingerprint=compute_policy_fingerprint(self.policy),
            ledger_version_before=ledger_ver_before,
            ledger_version_after=ledger_ver_after,
            request_ts=request.request_ts,
            score_reproduction_rule=SCORE_REPRODUCTION_RULE,
            stale_notices=stale_notices,
        )

        provisional_receipt = CourseRankReceipt(
            receipt_id=receipt_id,
            request_id=request.request_id,
            learner_id=request.learner_id,
            policy_version=str(self.policy.get("policy_version", "unknown")),
            evaluated_ts=request.request_ts,
            ledger_version_before=ledger_ver_before,
            ledger_version_after=ledger_ver_after,
            allocation_id=allocation_plan.allocation_id,
            requested_slots=request.requested_slots,
            effective_slots=allocation_plan.effective_slots,
            slate_size=len(diversity_outcome.slate),
            bucket_quotas=allocation_plan.bucket_quotas,
            bucket_filled=allocation_plan.bucket_filled,
            final_slate=tuple(item.to_dict() for item in diversity_outcome.slate),
            filtered_out=allocation_plan.filtered_out,
            deferred_cohort_ids=diversity_outcome.deferred_cohort_ids,
            evaluation_metrics=(
                diversity_outcome.metrics.to_dict() if diversity_outcome.metrics else {}
            ),
            conservation_checks=checks,
            conservation_passed=conservation_passed,
            future_leak_blocked_count=future_leak_count,
            ood_abstained_count=ood_abstained_count,
            exposures_recorded=exposures_recorded,
            export_path="",
            reproducibility_basis=reproducibility_basis,
        )

        export_path = export_receipt_json_atomic(
            export_dir=self.receipt_dir,
            receipt_id=receipt_id,
            payload=provisional_receipt.to_dict(),
        )
        final_receipt = CourseRankReceipt(
            **{**provisional_receipt.__dict__, "export_path": str(export_path)}
        )

        self.ledger_db.save_rank_receipt(
            receipt_id=receipt_id,
            request_id=request.request_id,
            learner_id=request.learner_id,
            ledger_version=ledger_ver_after,
            conservation_passed=conservation_passed,
            slate_size=final_receipt.slate_size,
            payload=final_receipt.to_dict(),
            export_path=str(export_path),
            created_ts=request.request_ts,
        )
        return final_receipt

    def reproduce_historical_receipt(
        self,
        original_receipt_id: str,
        replay_request: CourseRankRequest,
    ) -> dict[str, Any]:
        """Replay a historical query against its archived calibration batch without rescoring.

        The original receipt stays immutable. This returns the original score evidence plus a
        structured diff describing only what changed in the current ledger (halted/closed
        cohorts, parameter supersedure), so the caller gets the reproduction basis directly.
        """
        stored = self.ledger_db.list_rank_receipts(limit=10_000)
        original = next((row for row in stored if row["receipt_id"] == original_receipt_id), None)
        if original is None:
            raise KeyError(f"Unknown historical receipt id: {original_receipt_id}")
        original_payload = original["receipt"]
        basis = original_payload.get("reproducibility_basis") or {}
        anchor = basis.get("calibration_anchor") or {}
        anchor_id = anchor.get("calibration_id")

        replay = CourseRankRequest(
            request_id=f"{replay_request.request_id}-REPLAY",
            learner_id=replay_request.learner_id,
            request_ts=replay_request.request_ts,
            requested_slots=replay_request.requested_slots,
            weekly_available_hours=replay_request.weekly_available_hours,
            preferred_subjects=replay_request.preferred_subjects,
            skill_events=replay_request.skill_events,
            interaction_logs=replay_request.interaction_logs,
            candidate_cohort_ids=replay_request.candidate_cohort_ids,
            positive_cohort_ids=replay_request.positive_cohort_ids,
            calibration_anchor=anchor_id,
        )
        replayed_receipt = self.execute_ranking_request(replay, record_exposures=False)

        original_scores = {
            item["cohort_id"]: item["calibrated_completion"]
            for item in original_payload.get("final_slate", [])
        }
        replayed_scores = {
            item["cohort_id"]: item["calibrated_completion"]
            for item in replayed_receipt.final_slate
        }
        score_drift = {
            cid: {"original": original_scores[cid], "replayed": replayed_scores.get(cid)}
            for cid in original_scores
            if cid in replayed_scores and replayed_scores[cid] != original_scores[cid]
        }
        current_anchor = self.calibrator.active_provenance
        return {
            "original_receipt_id": original_receipt_id,
            "replayed_receipt_id": replayed_receipt.receipt_id,
            "archived_anchor": anchor,
            "active_anchor_now": current_anchor.to_dict(),
            "parameter_superseded": current_anchor.calibration_id != anchor_id,
            "score_drift": score_drift,
            "score_reproduction_exact": len(score_drift) == 0,
            "stale_notices": replayed_receipt.reproducibility_basis.to_dict()["stale_notices"]
            if replayed_receipt.reproducibility_basis
            else [],
            "original_receipt_immutable": True,
        }

    def list_recent_receipts(self, limit: int = 20) -> list[dict[str, Any]]:
        return self.ledger_db.list_rank_receipts(limit=limit)

