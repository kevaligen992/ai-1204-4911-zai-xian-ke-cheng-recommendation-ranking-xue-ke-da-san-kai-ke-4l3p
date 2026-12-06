"""Service facade for completion probability fusion, calibration, and OOD abstention.

Concurrency / hot-reload ruling
--------------------------------
The active temperature is guarded by an RLock so that a calibration fit (parameter hot reload)
and an in-flight ranking request never interleave into a torn parameter state. Every scoring
call snapshots the active provenance once and scores the entire candidate batch against that
single frozen temperature; concurrent calibrations therefore cannot mutate parameters under a
running ranking. Each calibration batch is persisted to the append-only SQLite archive, so a
service restart restores the exact active parameter set and historical receipts remain
reproducible against their archived batch.
"""

from __future__ import annotations

import hashlib
import json
import threading
import uuid
from typing import Any, Iterable, Sequence

from course_feed_ranker.completion_calibrator.contracts import (
    ACTIVE_CALIBRATION_ANCHOR,
    POLICY_SEED_CALIBRATION_ID,
    CalibrationFitReport,
    CalibrationProvenance,
    CalibrationSample,
    CalibratorConfig,
    CompletionPrediction,
    CompletionScoreInput,
)
from course_feed_ranker.completion_calibrator.logit_temperature_calibrator import (
    fit_temperature_scaler,
    score_batch_invariant,
    score_single_candidate_invariant,
)
from course_feed_ranker.core.cohort_ledger_db import CohortLedgerDB
from course_feed_ranker.learner_skill_matcher.contracts import SkillMatchAssessment


def compute_policy_fingerprint(policy: dict[str, Any]) -> str:
    """Deterministic fingerprint of the policy sections that govern scoring behavior."""
    scoped = {
        "policy_version": policy.get("policy_version"),
        "completion_calibrator": policy.get("completion_calibrator") or {},
        "slot_optimizer": policy.get("slot_optimizer") or {},
        "subject_diversity": policy.get("subject_diversity") or {},
        "instructor_fatigue": policy.get("instructor_fatigue") or {},
        "enrollment_clock": policy.get("enrollment_clock") or {},
        "skill_matcher": policy.get("skill_matcher") or {},
    }
    encoded = json.dumps(scoped, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()[:16].upper()


class CompletionCalibratorService:
    """Manages scalar temperature fitting and batch-invariant completion scoring."""

    def __init__(
        self,
        config: CalibratorConfig | None = None,
        ledger_db: CohortLedgerDB | None = None,
        policy: dict[str, Any] | None = None,
    ) -> None:
        self.config = config or CalibratorConfig()
        self.ledger_db = ledger_db
        self._policy = policy or {}
        self._lock = threading.RLock()
        self._temperature = self.config.default_temperature
        self._last_fit_report: CalibrationFitReport | None = None
        self._provenance = self._build_policy_seed_provenance()

    @classmethod
    def from_policy(
        cls,
        policy: dict[str, Any],
        ledger_db: CohortLedgerDB | None = None,
    ) -> "CompletionCalibratorService":
        service = cls(
            config=CalibratorConfig.from_policy(policy),
            ledger_db=ledger_db,
            policy=policy,
        )
        service.restore_from_archive()
        return service

    def _build_policy_seed_provenance(self) -> CalibrationProvenance:
        return CalibrationProvenance(
            calibration_id=POLICY_SEED_CALIBRATION_ID,
            batch_seq=0,
            temperature=float(self.config.default_temperature),
            policy_version=str(self._policy.get("policy_version", "unknown")),
            policy_fingerprint=compute_policy_fingerprint(self._policy) if self._policy else "",
            source="policy_seed",
            status="POLICY_SEED",
            ledger_version=0,
            created_ts=0,
        )

    # ------------------------------------------------------------------ restore / archive
    def restore_from_archive(self) -> CalibrationProvenance:
        """Rebuild the in-memory active parameter from the durable archive (restart-safe)."""
        with self._lock:
            if self.ledger_db is None:
                return self._provenance
            row = self.ledger_db.get_active_calibration()
            if row is None:
                self._temperature = float(self.config.default_temperature)
                self._provenance = self._build_policy_seed_provenance()
                return self._provenance
            provenance = CalibrationProvenance(
                calibration_id=str(row["calibration_id"]),
                batch_seq=int(row["batch_seq"]),
                temperature=float(row["fitted_temperature"]),
                policy_version=str(row["policy_version"]),
                policy_fingerprint=str(row["policy_fingerprint"]),
                source="archive",
                status=str(row["status"]),
                ledger_version=int(row["ledger_version"]),
                created_ts=int(row["created_ts"]),
            )
            self._temperature = provenance.temperature
            self._provenance = provenance
            return provenance

    def archive_fit_report(
        self,
        report: CalibrationFitReport,
        previous_temperature: float,
        created_ts: int,
    ) -> CalibrationProvenance:
        """Persist a fitted batch to the append-only archive and activate it atomically."""
        if self.ledger_db is None:
            # In-memory fallback (unit tests without a ledger): still expose a stable anchor.
            return CalibrationProvenance(
                calibration_id=f"CAL-MEM-{uuid.uuid4().hex[:12].upper()}",
                batch_seq=self._provenance.batch_seq + 1,
                temperature=report.fitted_temperature,
                policy_version=str(self._policy.get("policy_version", "unknown")),
                policy_fingerprint=compute_policy_fingerprint(self._policy),
                source="archive",
                status="ACTIVE",
                ledger_version=0,
                created_ts=int(created_ts),
            )
        digest = hashlib.sha256(
            f"{report.fitted_temperature!r}|{report.sample_count}|{created_ts}|{uuid.uuid4().hex}".encode("utf-8")
        ).hexdigest()[:12].upper()
        calibration_id = f"CAL-{digest}"
        fit_payload = {
            "report": report.to_dict(),
            "config": {
                "temp_search_low": self.config.temp_search_low,
                "temp_search_high": self.config.temp_search_high,
                "ece_bins": self.config.ece_bins,
                "ood_zscore_threshold": self.config.ood_zscore_threshold,
                "ood_fallback_probability": self.config.ood_fallback_probability,
                "known_subjects": sorted(self.config.known_subjects),
            },
        }
        row = self.ledger_db.save_calibration_archive(
            calibration_id=calibration_id,
            fitted_temperature=report.fitted_temperature,
            previous_temperature=previous_temperature,
            policy_version=str(self._policy.get("policy_version", "unknown")),
            policy_fingerprint=compute_policy_fingerprint(self._policy),
            config_json=json.dumps(fit_payload["config"], ensure_ascii=False, sort_keys=True),
            fit_report_json=json.dumps(report.to_dict(), ensure_ascii=False, sort_keys=True),
            sample_count=report.sample_count,
            created_ts=int(created_ts),
        )
        return CalibrationProvenance(
            calibration_id=str(row["calibration_id"]),
            batch_seq=int(row["batch_seq"]),
            temperature=float(row["fitted_temperature"]),
            policy_version=str(row["policy_version"]),
            policy_fingerprint=str(row["policy_fingerprint"]),
            source="archive",
            status=str(row["status"]),
            ledger_version=int(row["ledger_version"]),
            created_ts=int(row["created_ts"]),
        )

    # ------------------------------------------------------------------ active state views
    @property
    def active_temperature(self) -> float:
        with self._lock:
            return self._temperature

    @property
    def active_provenance(self) -> CalibrationProvenance:
        with self._lock:
            return self._provenance

    @property
    def last_fit_report(self) -> CalibrationFitReport | None:
        return self._last_fit_report

    def resolve_provenance(self, anchor: str | None = None) -> CalibrationProvenance:
        """Resolve a calibration anchor: ACTIVE (default) or an explicit archived batch id."""
        with self._lock:
            if anchor is None or anchor == ACTIVE_CALIBRATION_ANCHOR:
                return self._provenance
            if self.ledger_db is None:
                if anchor == self._provenance.calibration_id:
                    return self._provenance
                raise KeyError(f"Calibration archive unavailable without a ledger: {anchor}")
            row = self.ledger_db.get_calibration_archive(anchor)
            if row is None:
                raise KeyError(f"Unknown calibration archive id: {anchor}")
            return CalibrationProvenance(
                calibration_id=str(row["calibration_id"]),
                batch_seq=int(row["batch_seq"]),
                temperature=float(row["fitted_temperature"]),
                policy_version=str(row["policy_version"]),
                policy_fingerprint=str(row["policy_fingerprint"]),
                source="archive",
                status=str(row["status"]),
                ledger_version=int(row["ledger_version"]),
                created_ts=int(row["created_ts"]),
            )

    # ------------------------------------------------------------------ fitting / hot reload
    def parse_calibration_samples(
        self, raw_pairs: Iterable[dict[str, Any]]
    ) -> list[CalibrationSample]:
        return [
            CalibrationSample(logit=float(row["logit"]), completed=int(row["completed"]))
            for row in raw_pairs
        ]

    def fit_temperature(
        self,
        samples: Sequence[CalibrationSample],
        now_ts: int | None = None,
    ) -> tuple[CalibrationFitReport, CalibrationProvenance]:
        """Fit, archive, and activate a new temperature under the write lock.

        Concurrent ranking calls keep using their own snapshot; the swap of the active
        parameter is a single locked critical section, so calibration and scheduling can
        never corrupt each other's parameters.
        """
        with self._lock:
            report = fit_temperature_scaler(samples, self.config)
            previous_temperature = self._temperature
            created_ts = int(now_ts) if now_ts is not None else 0
            provenance = self.archive_fit_report(report, previous_temperature, created_ts)
            self._temperature = report.fitted_temperature
            self._last_fit_report = report
            self._provenance = provenance
            return report, provenance

    def build_inputs_from_matches(
        self,
        cohort_rows: Iterable[dict[str, Any]],
        skill_matches: dict[str, SkillMatchAssessment],
    ) -> list[CompletionScoreInput]:
        inputs: list[CompletionScoreInput] = []
        for row in cohort_rows:
            cid = str(row["cohort_id"])
            match = skill_matches.get(cid)
            readiness = match.prereq_readiness if match else 0.5
            commit_ratio = match.weekly_commitment_ratio if match else 0.8
            inputs.append(
                CompletionScoreInput(
                    cohort_id=cid,
                    subject=str(row["subject"]),
                    head_logits=tuple(float(v) for v in (row.get("head_logits") or [0.0])),
                    prereq_readiness=readiness,
                    course_hours=float(row.get("course_hours", 20.0)),
                    weekly_commitment_ratio=commit_ratio,
                    is_padding=bool(row.get("is_padding", False)),
                )
            )
        return inputs

    def score_single(
        self,
        item: CompletionScoreInput,
        provenance: CalibrationProvenance | None = None,
    ) -> CompletionPrediction:
        anchor = provenance or self.active_provenance
        return score_single_candidate_invariant(item, anchor.temperature, self.config)

    def score_batch(
        self,
        items: Iterable[CompletionScoreInput],
        drop_padding: bool = False,
        provenance: CalibrationProvenance | None = None,
    ) -> list[CompletionPrediction]:
        anchor = provenance or self.active_provenance
        preds = score_batch_invariant(items, anchor.temperature, self.config)
        if drop_padding:
            return [p for p in preds if not p.is_padding]
        return preds

    def score_batch_map(
        self,
        items: Iterable[CompletionScoreInput],
        provenance: CalibrationProvenance | None = None,
    ) -> tuple[dict[str, CompletionPrediction], CalibrationProvenance]:
        anchor = provenance or self.active_provenance
        preds = self.score_batch(items, drop_padding=True, provenance=anchor)
        return {p.cohort_id: p for p in preds}, anchor

    def list_archive(self, limit: int = 20) -> list[dict[str, Any]]:
        if self.ledger_db is None:
            return [self._provenance.to_dict()]
        return self.ledger_db.list_calibration_archive(limit=limit)
