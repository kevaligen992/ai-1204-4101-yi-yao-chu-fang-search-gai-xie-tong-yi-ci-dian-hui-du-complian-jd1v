"""End-to-end orchestrator wiring M1..M6 with persisted audit lineage and rollback reconciliation."""

from __future__ import annotations

import json
import uuid
from pathlib import Path
from typing import Any

from rx_synonym_router.core import (
    IdempotencyConflictError,
    LexiconDatabase,
    QueryValidationError,
    load_rx_policy,
    now_utc_iso,
)
from rx_synonym_router.dosage_extractor.contracts import DosagePolicy
from rx_synonym_router.dosage_extractor.service import DosageExtractorService
from rx_synonym_router.generic_expander.contracts import ExpanderPolicy
from rx_synonym_router.generic_expander.service import GenericExpanderService
from rx_synonym_router.lexicon_release.contracts import LexiconVersionPayload, RollbackReceipt
from rx_synonym_router.lexicon_release.service import LexiconReleaseService
from rx_synonym_router.pharma_tokenizer.contracts import TokenizerPolicy
from rx_synonym_router.pharma_tokenizer.service import PharmaTokenizerService
from rx_synonym_router.query_tree_builder.contracts import BeamGuardConfig
from rx_synonym_router.query_tree_builder.service import QueryTreeBuilderService
from rx_synonym_router.rx_compliance_gate.contracts import ComplianceAction, CompliancePolicy
from rx_synonym_router.rx_compliance_gate.service import RxComplianceGateService

from .contracts import (
    AuditEventType,
    ModuleLineageStage,
    PipelineOutcome,
    RequestReceiptView,
    RewriteReceipt,
    RollbackReconciliation,
    VersionLineageSummary,
)
from .lineage_ledger import LineageLedgerStore, compute_idempotency_key


def _action_to_event_type(action: ComplianceAction) -> AuditEventType:
    if action == ComplianceAction.BLOCK_CONTRABAND:
        return AuditEventType.BLOCK_EMBARGO_ISSUED
    if action == ComplianceAction.REQUIRE_RX_VERIFY:
        return AuditEventType.REWRITE_RX_GATED
    if action == ComplianceAction.DEFER_OOD_REVIEW:
        return AuditEventType.OOD_DEFERRED
    return AuditEventType.REWRITE_ALLOWED


class RewriteAuditOrchestrator:
    """Coordinates query tokenization, dosage parsing, lexicon canary resolution, compliance, AST, and audit."""

    def __init__(
        self,
        db: LexiconDatabase,
        policy: dict[str, Any] | None = None,
    ) -> None:
        self.db = db
        self.policy = policy if policy is not None else load_rx_policy()
        self.tokenizer = PharmaTokenizerService(
            policy=TokenizerPolicy.from_mapping(self.policy.get("tokenizer"))
        )
        self.dosage = DosageExtractorService(
            policy=DosagePolicy.from_mapping(self.policy.get("dosage"))
        )
        self.lexicon = LexiconReleaseService(db)
        self.expander = GenericExpanderService(
            policy=ExpanderPolicy.from_mapping(self.policy.get("expander"))
        )
        self.compliance = RxComplianceGateService(
            policy=CompliancePolicy.from_mapping(self.policy.get("compliance"))
        )
        self.tree_builder = QueryTreeBuilderService(
            config=BeamGuardConfig.from_mapping(self.policy.get("beam_rewriter"))
        )
        self._ledger = LineageLedgerStore(db)
        self._sync_tokenizer_vocab()

    def _sync_tokenizer_vocab(self) -> None:
        for spec in self.lexicon.list_versions():
            terms = self.lexicon.collect_known_terms(spec.version_id)
            self.tokenizer.register_vocab_terms(terms)

    def publish_lexicon(self, raw_payload: dict[str, Any]) -> LexiconVersionPayload:
        """Publish a new dictionary release, register its vocab, and invalidate stale caches."""
        payload = self.lexicon.publish_from_dict(raw_payload)
        terms = self.lexicon.collect_known_terms(payload.spec.version_id)
        self.tokenizer.register_vocab_terms(terms)
        return payload

    def publish_lexicon_file(self, json_path: str | Path) -> LexiconVersionPayload:
        """Publish a dictionary release loaded from a JSON file."""
        payload = self.lexicon.publish_from_file(json_path)
        terms = self.lexicon.collect_known_terms(payload.spec.version_id)
        self.tokenizer.register_vocab_terms(terms)
        return payload

    def execute_rewrite(
        self,
        *,
        raw_query: str,
        user_id: str = "u-anonymous",
        channel: str | None = None,
        request_id: str | None = None,
        evaluated_at: str | None = None,
    ) -> PipelineOutcome:
        """Execute full 7-module pharmaceutical search query rewrite and persist audit receipt.

        Idempotency contract (one receipt per request_id):
          * The first call for a request_id runs the pipeline and appends exactly one receipt.
          * Retries/concurrent duplicates with the same (query, channel) return the first
            outcome straight from the persisted snapshot — no pipeline re-run, no new receipt.
          * Reusing the request_id with a different query or channel raises
            ``IdempotencyConflictError``; the original receipt is never overwritten.
          * The check happens before dictionary resolution, so a request id whose dictionary
            version was later rolled back can never produce a second conclusion.
        """
        if not isinstance(raw_query, str) or not raw_query.strip():
            raise QueryValidationError("Field 'query' must be a non-empty string.")
        eff_channel = channel or str(self.policy.get("default_channel", "app_search"))
        if not eff_channel.strip():
            raise QueryValidationError("Field 'channel' must be a non-empty string.")
        eff_req_id = (request_id or f"req-{uuid.uuid4().hex[:10]}").strip()
        if not eff_req_id:
            raise QueryValidationError("Field 'request_id' must be a non-empty string.")
        eff_time = evaluated_at or now_utc_iso()
        idem_key = compute_idempotency_key(raw_query, eff_channel)

        # Idempotency gate: resolve any pre-existing receipt before touching the pipeline.
        existing = self._ledger.find_receipt_by_request_id(eff_req_id)
        if existing is not None:
            return self._replay_existing_outcome(existing, idem_key)

        # Stage 1: Resolve active dictionary release for (channel, user_id, timestamp).
        resolution = self.lexicon.resolve_for_request(
            channel=eff_channel,
            user_id=user_id,
            evaluated_at=eff_time,
        )
        self.tokenizer.register_vocab_terms(self.lexicon.collect_known_terms(resolution.version_id))

        # Stage 2: NFKC normalization & offset-aligned tokenization (M1).
        normalized = self.tokenizer.tokenize(raw_query)

        # Stage 3: Dosage strength, pack count, and formulation extraction (M2).
        dosage_res = self.dosage.extract(normalized)

        # Stage 4: Order-independent canonical generic expansion with fingerprint-scoped cache (M4).
        expansion_res = self.expander.expand_for_resolution(resolution, dosage_res.residual_terms)

        # Stage 5: Priority-resolved compliance embargo & calibrated OOD rejection (M5).
        verdict = self.compliance.evaluate(
            resolution=resolution,
            normalized=normalized,
            dosage=dosage_res,
            expansion=expansion_res,
        )

        # Stage 6: Beam-guarded Boolean/Boosted query rewrite tree compilation (M6).
        tree = self.tree_builder.build_tree(
            normalized=normalized,
            dosage=dosage_res,
            expansion=expansion_res,
            verdict=verdict,
        )

        matched_surface = {c.source_term for c in expansion_res.candidates}
        if verdict.winning_rule is not None:
            matched_surface.add(verdict.winning_rule.term)
        highlights = tuple(self.tokenizer.build_highlight_spans(normalized, matched_surface))

        # Stage 7: Persist tamper-evident multi-module lineage receipt (M7).
        lineage = (
            ModuleLineageStage(
                module_name="pharma_tokenizer",
                status="ok",
                summary={
                    "token_count": len(normalized.tokens),
                    "dropped_zero_width": normalized.dropped_zero_width_count,
                    "combining_folded": normalized.combining_folded_count,
                },
            ),
            ModuleLineageStage(
                module_name="dosage_extractor",
                status="ok",
                summary={
                    "spec_count": len(dosage_res.specs),
                    "route_hint": dosage_res.route_hint,
                    "formulations": [f.value for f in dosage_res.formulations],
                },
            ),
            ModuleLineageStage(
                module_name="lexicon_release",
                status="ok",
                summary={
                    "version_id": resolution.version_id,
                    "fingerprint": resolution.fingerprint,
                    "user_bucket": resolution.user_bucket,
                },
            ),
            ModuleLineageStage(
                module_name="generic_expander",
                status="cache_hit" if expansion_res.cache_hit else "computed",
                summary={
                    "candidate_count": len(expansion_res.candidates),
                    "matched_ratio": round(expansion_res.matched_ratio, 4),
                    "unknown_count": len(expansion_res.unknown_terms),
                },
            ),
            ModuleLineageStage(
                module_name="rx_compliance_gate",
                status=verdict.action.value,
                summary={
                    "risk_category": verdict.risk_category,
                    "matched_rules": len(verdict.matched_rules),
                    "calibrated_confidence": round(verdict.calibration.calibrated_confidence, 4),
                },
            ),
            ModuleLineageStage(
                module_name="query_tree_builder",
                status=tree.status,
                summary={
                    "expanded_terms": tree.total_expanded_terms,
                    "truncated": tree.truncated_by_guard,
                    "repeat_guard_triggers": tree.repeat_guard_triggers,
                },
            ),
        )

        receipt = self._ledger.append_receipt(
            request_id=eff_req_id,
            user_id=user_id,
            channel=eff_channel,
            event_type=_action_to_event_type(verdict.action),
            raw_query=raw_query,
            normalized_query=normalized.normalized_text,
            lexicon_version_id=resolution.version_id,
            lexicon_fingerprint=resolution.fingerprint,
            compliance_action=verdict.action.value,
            block_notice_code=verdict.block_notice.notice_code if verdict.block_notice else "",
            confidence_score=verdict.calibration.calibrated_confidence,
            expanded_terms=expansion_res.all_expanded_terms,
            dosage_keys=tuple(s.canonical_key for s in dosage_res.specs),
            query_dsl=tree.dsl,
            lineage=lineage,
            idempotency_key=idem_key,
            outcome_snapshot="",
        )

        outcome = PipelineOutcome(
            request_id=eff_req_id,
            receipt=receipt,
            query_tree=tree.to_dict(),
            compliance=verdict.to_dict(),
            dosage=dosage_res.to_dict(),
            expansion=expansion_res.to_dict(),
            lexicon=resolution.to_dict(),
            highlights=highlights,
        )
        # Persist the full outcome alongside the receipt so exact replays need no pipeline rerun.
        self._ledger.attach_outcome_snapshot(eff_req_id, json.dumps(outcome.to_dict(), ensure_ascii=False))
        return outcome

    def _replay_existing_outcome(
        self,
        existing: RewriteReceipt,
        incoming_idem_key: str,
    ) -> PipelineOutcome:
        """Return the first outcome for a request id, rejecting mismatched idempotency keys."""
        if existing.idempotency_key and existing.idempotency_key != incoming_idem_key:
            raise IdempotencyConflictError(
                f"request_id '{existing.request_id}' was already committed with a different "
                "(query, channel) pair; the original receipt cannot be overwritten.",
                details={
                    "request_id": existing.request_id,
                    "committed_receipt_id": existing.receipt_id,
                    "committed_channel": existing.channel,
                    "committed_raw_query": existing.raw_query,
                },
            )
        snapshot = self._ledger.load_outcome_snapshot(existing.request_id)
        if snapshot is not None:
            return PipelineOutcome(
                request_id=snapshot["request_id"],
                receipt=existing,
                query_tree=snapshot["query_tree"],
                compliance=snapshot["compliance"],
                dosage=snapshot["dosage"],
                expansion=snapshot["expansion"],
                lexicon=snapshot["lexicon"],
                highlights=tuple(snapshot["highlights"]),
            )
        # Legacy receipts (pre-snapshot schema) still replay deterministically from the receipt.
        return PipelineOutcome(
            request_id=existing.request_id,
            receipt=existing,
            query_tree={"dsl": existing.query_dsl, "status": existing.event_type.value},
            compliance={"action": existing.compliance_action},
            dosage={"specs": [{"canonical_key": key} for key in existing.dosage_keys]},
            expansion={"all_expanded_terms": list(existing.expanded_terms)},
            lexicon={
                "version_id": existing.lexicon_version_id,
                "fingerprint": existing.lexicon_fingerprint,
                "channel": existing.channel,
            },
            highlights=(),
        )

    def get_receipt_snapshot(self, request_id: str) -> dict[str, Any] | None:
        """Return the persisted outcome snapshot for a request id, or None if not yet seen."""
        return self._ledger.load_outcome_snapshot(request_id)

    def lookup_receipt(self, request_id: str) -> RequestReceiptView:
        """Return the single receipt for a request id, annotated with current dictionary validity.

        The lookup never recomputes anything: it reads the one committed receipt, checks whether
        its backing dictionary version is still ACTIVE, and verifies the SHA-256 hash chain.
        """
        receipt = self._ledger.get_receipt_by_request_id(request_id)
        lexicon_status = self._ledger.get_lexicon_status(receipt.lexicon_version_id)
        chain_ok, _ = self._ledger.verify_chain_integrity()
        return RequestReceiptView(
            receipt=receipt,
            lexicon_status=lexicon_status,
            decision_valid=(lexicon_status == "ACTIVE"),
            replay_of_request_id=True,
            chain_verified=chain_ok,
        )

    def rollback_and_reconcile(
        self,
        *,
        channel: str,
        target_version_id: str,
        reason: str,
        operator: str = "system",
        extend_effective_to: str | None = None,
        replay_timestamp: str | None = None,
    ) -> tuple[RollbackReceipt, RollbackReconciliation]:
        """Roll back a dictionary channel, invalidate stale caches, and reconcile impacted receipts."""
        # Collect prior active fingerprints before rolling back so we can explicitly invalidate them.
        prior_specs = self.lexicon.list_versions(channel=channel)
        prior_fps = {s.version_id: s.fingerprint for s in prior_specs}

        rb_receipt = self.lexicon.rollback_channel(
            channel=channel,
            target_version_id=target_version_id,
            reason=reason,
            operator=operator,
            extend_effective_to=extend_effective_to,
        )

        evicted = 0
        for vid in rb_receipt.rolled_back_versions:
            old_fp = prior_fps.get(vid)
            if old_fp:
                evicted += self.expander.invalidate_fingerprint(old_fp)
        old_target_fp = prior_fps.get(target_version_id)
        if old_target_fp and old_target_fp != rb_receipt.restored_fingerprint:
            evicted += self.expander.invalidate_fingerprint(old_target_fp)

        # Inspect historical receipts served by rolled-back versions and compare against restored version.
        impacted_receipts: list[RewriteReceipt] = []
        for vid in rb_receipt.rolled_back_versions:
            impacted_receipts.extend(self._ledger.list_receipts(lexicon_version_id=vid, limit=200))

        restored_payload = self.lexicon.get_version(target_version_id)
        eval_ts = replay_timestamp or restored_payload.spec.effective_from

        deltas: list[dict[str, Any]] = []
        for old_rcpt in impacted_receipts:
            new_res = self.lexicon.resolve_for_request(
                channel=channel,
                user_id=old_rcpt.user_id,
                evaluated_at=eval_ts,
            )
            norm = self.tokenizer.tokenize(old_rcpt.raw_query)
            dose = self.dosage.extract(norm)
            exp = self.expander.expand_for_resolution(new_res, dose.residual_terms, bypass_cache=True)
            verd = self.compliance.evaluate(
                resolution=new_res,
                normalized=norm,
                dosage=dose,
                expansion=exp,
            )
            if (
                verd.action.value != old_rcpt.compliance_action
                or set(exp.all_expanded_terms) != set(old_rcpt.expanded_terms)
            ):
                deltas.append(
                    {
                        "receipt_id": old_rcpt.receipt_id,
                        "request_id": old_rcpt.request_id,
                        "raw_query": old_rcpt.raw_query,
                        "before_version": old_rcpt.lexicon_version_id,
                        "before_action": old_rcpt.compliance_action,
                        "after_version": target_version_id,
                        "after_action": verd.action.value,
                        "before_terms": list(old_rcpt.expanded_terms),
                        "after_terms": list(exp.all_expanded_terms),
                    }
                )

        reconciliation = RollbackReconciliation(
            rollback_event_id=rb_receipt.event_id,
            channel=channel,
            rolled_back_versions=rb_receipt.rolled_back_versions,
            restored_version_id=rb_receipt.restored_version_id,
            restored_fingerprint=rb_receipt.restored_fingerprint,
            inspected_receipts=len(impacted_receipts),
            decision_deltas=tuple(deltas),
            cache_entries_invalidated=evicted,
        )
        return rb_receipt, reconciliation

    def list_receipts(
        self,
        *,
        lexicon_version_id: str | None = None,
        compliance_action: str | None = None,
        limit: int = 50,
    ) -> list[RewriteReceipt]:
        return self._ledger.list_receipts(
            lexicon_version_id=lexicon_version_id,
            compliance_action=compliance_action,
            limit=limit,
        )

    def summarize_version_lineage(self, lexicon_version_id: str) -> VersionLineageSummary:
        return self._ledger.summarize_by_version(lexicon_version_id)

    def verify_audit_chain(self) -> tuple[bool, int]:
        return self._ledger.verify_chain_integrity()
