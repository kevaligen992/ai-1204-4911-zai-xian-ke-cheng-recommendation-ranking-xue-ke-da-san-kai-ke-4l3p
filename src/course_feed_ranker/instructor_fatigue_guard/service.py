"""Service facade for SQLite WAL instructor exposure ledger and cohort seat management."""

from __future__ import annotations

from typing import Any, Iterable

from course_feed_ranker.core.cohort_ledger_db import (
    CohortInventoryRecord,
    CohortLedgerDB,
    LifecycleTransitionError,
)
from course_feed_ranker.instructor_fatigue_guard.contracts import (
    CohortAvailabilityAssessment,
    FatigueGuardConfig,
    InstructorExposureRecord,
    InstructorFatigueStatus,
)
from course_feed_ranker.instructor_fatigue_guard.fatigue_ledger_engine import (
    aggregate_instructor_exposures,
    compute_window_start_ts,
    evaluate_cohorts_availability,
)


class InstructorFatigueGuardService:
    """Persists instructor exposure windows and manages cohort seat status in SQLite WAL."""

    def __init__(
        self,
        ledger_db: CohortLedgerDB,
        config: FatigueGuardConfig | None = None,
    ) -> None:
        self.ledger_db = ledger_db
        self.config = config or FatigueGuardConfig()

    @classmethod
    def from_policy(
        cls, policy: dict[str, Any], ledger_db: CohortLedgerDB
    ) -> "InstructorFatigueGuardService":
        return cls(ledger_db=ledger_db, config=FatigueGuardConfig.from_policy(policy))

    def seed_exposures(self, raw_exposures: Iterable[dict[str, Any]]) -> int:
        payload = [
            {
                "learner_id": str(row["learner_id"]),
                "instructor_id": str(row["instructor_id"]),
                "cohort_id": str(row["cohort_id"]),
                "exposed_ts": int(row["exposed_ts"]),
                "request_id": str(row.get("request_id", "SEED")),
            }
            for row in raw_exposures
        ]
        return self.ledger_db.record_instructor_exposures(payload)

    def load_fatigue_map(
        self, learner_id: str, now_ts: int
    ) -> dict[str, InstructorFatigueStatus]:
        window_start = compute_window_start_ts(now_ts, self.config.lookback_hours)
        rows = self.ledger_db.list_learner_exposures(learner_id, window_start, now_ts)
        records = [
            InstructorExposureRecord(
                learner_id=str(r["learner_id"]),
                instructor_id=str(r["instructor_id"]),
                cohort_id=str(r["cohort_id"]),
                exposed_ts=int(r["exposed_ts"]),
                request_id=str(r["request_id"]),
            )
            for r in rows
        ]
        return aggregate_instructor_exposures(learner_id, records, now_ts, self.config)

    def assess_cohorts(
        self,
        learner_id: str,
        cohorts: Iterable[CohortInventoryRecord],
        now_ts: int,
    ) -> tuple[dict[str, CohortAvailabilityAssessment], dict[str, InstructorFatigueStatus]]:
        fatigue_map = self.load_fatigue_map(learner_id, now_ts)
        assessments = evaluate_cohorts_availability(cohorts, learner_id, fatigue_map, self.config)
        return assessments, fatigue_map

    def record_slate_exposures(
        self,
        learner_id: str,
        request_id: str,
        exposed_items: Iterable[tuple[str, str]],
        now_ts: int,
    ) -> int:
        """Persist new exposures (cohort_id, instructor_id) after slate finalization."""
        rows = [
            {
                "learner_id": learner_id,
                "instructor_id": instructor_id,
                "cohort_id": cohort_id,
                "exposed_ts": int(now_ts),
                "request_id": request_id,
            }
            for cohort_id, instructor_id in exposed_items
        ]
        return self.ledger_db.record_instructor_exposures(rows)

    def adjust_cohort_seats(
        self,
        cohort_id: str,
        delta_seats: int,
        now_ts: int,
        expected_version: int | None = None,
    ) -> tuple[CohortInventoryRecord, int]:
        return self.ledger_db.update_cohort_seats(
            cohort_id=cohort_id,
            delta_seats=delta_seats,
            now_ts=now_ts,
            expected_version=expected_version,
        )

    def halt_enrollment(
        self,
        cohort_id: str,
        reason: str,
        requested_by: str,
        now_ts: int,
        expected_version: int | None = None,
    ) -> tuple[CohortInventoryRecord, int]:
        """Stop enrollment of a hot/popular cohort while freezing its remaining seats."""
        return self.ledger_db.transition_cohort_status(
            cohort_id=cohort_id,
            to_status="ENROLLMENT_HALTED",
            reason=reason,
            requested_by=requested_by,
            now_ts=now_ts,
            expected_version=expected_version,
        )

    def conclude_cohort(
        self,
        cohort_id: str,
        reason: str,
        requested_by: str,
        now_ts: int,
        expected_version: int | None = None,
    ) -> tuple[CohortInventoryRecord, int]:
        """Seal a cohort as CONCLUDED; later events can never retroactively mutate it."""
        return self.ledger_db.transition_cohort_status(
            cohort_id=cohort_id,
            to_status="CONCLUDED",
            reason=reason,
            requested_by=requested_by,
            now_ts=now_ts,
            expected_version=expected_version,
        )

    def register_late_withdrawal(
        self,
        cohort_id: str,
        now_ts: int,
        requested_by: str = "WITHDRAWAL",
    ) -> dict[str, Any]:
        """Record a late drop without ever rewriting a concluded cohort's terminal state.

        Seat reclamation is allowed only while the cohort is still OPEN/FULL; a
        LifecycleTransitionError is raised for sealed cohorts so the finished state stays
        immutable for downstream reconciliation and historical receipt reproduction.
        """
        record = self.ledger_db.get_cohort(cohort_id)
        if record is None:
            raise KeyError(f"Unknown cohort_id: {cohort_id}")
        status = record.cohort_status.upper()
        if status in {"CONCLUDED", "CANCELLED"}:
            raise LifecycleTransitionError(
                f"Late withdrawal rejected: cohort {cohort_id} is {status} and its "
                "terminal state must not be retroactively altered"
            )
        if status == "ENROLLMENT_HALTED":
            # Halted cohorts keep frozen seat inventory: the withdrawal is audited, not re-seated.
            return {
                "cohort_id": cohort_id,
                "cohort_status": record.cohort_status,
                "seat_delta_applied": 0,
                "reclaimed_seat": False,
                "note": "enrollment_halted_frozen_inventory_withdrawal_recorded_without_reseat",
            }
        updated, ledger_ver = self.ledger_db.update_cohort_seats(
            cohort_id=cohort_id,
            delta_seats=1,
            now_ts=now_ts,
            expected_version=record.version,
        )
        return {
            "cohort_id": cohort_id,
            "cohort_status": updated.cohort_status,
            "seat_delta_applied": 1,
            "reclaimed_seat": True,
            "remaining_seats": updated.remaining_seats,
            "ledger_version": ledger_ver,
            "requested_by": requested_by,
        }
