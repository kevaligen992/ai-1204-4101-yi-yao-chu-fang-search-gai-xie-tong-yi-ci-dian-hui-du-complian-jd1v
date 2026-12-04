"""Tests for per-request-id idempotent receipts and rollback-driven decision invalidation."""

from __future__ import annotations

import tempfile
import threading
import unittest
from pathlib import Path

from rx_synonym_router.core import IdempotencyConflictError, LexiconDatabase, ReceiptNotFoundError
from rx_synonym_router.rewrite_audit_log import RewriteAuditOrchestrator

SAMPLE_V1 = Path(__file__).resolve().parents[1] / "sample_data" / "lexicon_v1_baseline.json"
SAMPLE_V2 = Path(__file__).resolve().parents[1] / "sample_data" / "lexicon_v2_canary.json"


class TestIdempotentReceipts(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="test_idem_")
        self.db = LexiconDatabase(
            Path(self._tmp.name) / "idem.db",
            manifest_dir=Path(self._tmp.name) / "manifests",
        )
        self.orch = RewriteAuditOrchestrator(self.db)
        self.orch.publish_lexicon_file(SAMPLE_V1)
        self.canary_uid = next(
            f"u-{i}"
            for i in range(200)
            if self.orch.lexicon.preview_user_bucket("app_search", f"u-{i}") < 50
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _rewrite(self, *, request_id: str, query: str = "芬必得 300mg", channel: str = "app_search", at: str = "2026-12-05T10:00:00Z"):
        return self.orch.execute_rewrite(
            raw_query=query,
            user_id=self.canary_uid,
            channel=channel,
            request_id=request_id,
            evaluated_at=at,
        )

    def test_retry_same_request_id_returns_first_receipt_without_duplicate(self) -> None:
        """A retried request id replays the first outcome and never appends a second receipt."""
        first = self._rewrite(request_id="req-once-001")
        second = self._rewrite(request_id="req-once-001")
        third = self._rewrite(request_id="req-once-001")

        self.assertEqual(first.receipt.receipt_id, second.receipt.receipt_id)
        self.assertEqual(first.receipt.receipt_id, third.receipt.receipt_id)
        self.assertEqual(second.query_tree, first.query_tree)
        self.assertEqual(second.compliance, first.compliance)
        self.assertEqual(third.lexicon, first.lexicon)

        receipts = self.orch.list_receipts(limit=100)
        self.assertEqual(len([r for r in receipts if r.request_id == "req-once-001"]), 1)
        ok, total = self.orch.verify_audit_chain()
        self.assertTrue(ok)
        self.assertEqual(total, 1)

    def test_concurrent_duplicate_requests_share_one_receipt(self) -> None:
        """Parallel calls carrying the same request id collapse onto a single committed receipt."""
        outcomes: list = []
        errors: list[Exception] = []
        barrier = threading.Barrier(8)

        def worker() -> None:
            barrier.wait()
            try:
                outcomes.append(self._rewrite(request_id="req-concurrent-001"))
            except Exception as exc:  # pragma: no cover - recorded for assertion
                errors.append(exc)

        threads = [threading.Thread(target=worker) for _ in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        self.assertEqual(errors, [])
        self.assertEqual(len(outcomes), 8)
        receipt_ids = {o.receipt.receipt_id for o in outcomes}
        self.assertEqual(len(receipt_ids), 1)
        ok, total = self.orch.verify_audit_chain()
        self.assertTrue(ok)
        self.assertEqual(total, 1)

    def test_same_request_id_different_query_is_rejected_and_keeps_first_receipt(self) -> None:
        """Reusing a request id with a different query conflicts; the original receipt survives."""
        first = self._rewrite(request_id="req-conflict-q", query="芬必得 300mg")
        with self.assertRaises(IdempotencyConflictError) as ctx:
            self._rewrite(request_id="req-conflict-q", query="泰诺林 100ml")
        self.assertEqual(ctx.exception.code, "IDEMPOTENCY_REQUEST_CONFLICT")
        self.assertEqual(ctx.exception.details["committed_receipt_id"], first.receipt.receipt_id)

        view = self.orch.lookup_receipt("req-conflict-q")
        self.assertEqual(view.receipt.receipt_id, first.receipt.receipt_id)
        self.assertEqual(view.receipt.raw_query, "芬必得 300mg")

    def test_same_request_id_different_channel_is_rejected(self) -> None:
        """Reusing a request id across channels conflicts because the idempotency key differs."""
        first = self._rewrite(request_id="req-conflict-c", channel="app_search")
        with self.assertRaises(IdempotencyConflictError):
            self._rewrite(request_id="req-conflict-c", channel="mini_program")
        view = self.orch.lookup_receipt("req-conflict-c")
        self.assertEqual(view.receipt.channel, "app_search")
        self.assertEqual(view.receipt.receipt_id, first.receipt.receipt_id)

    def test_lookup_by_request_id_returns_exactly_one_receipt(self) -> None:
        """Request-id lookup returns the unique receipt plus chain/validity metadata."""
        outcome = self._rewrite(request_id="req-lookup-001")
        view = self.orch.lookup_receipt("req-lookup-001")
        self.assertEqual(view.receipt.request_id, "req-lookup-001")
        self.assertEqual(view.receipt.receipt_id, outcome.receipt.receipt_id)
        self.assertEqual(view.lexicon_status, "ACTIVE")
        self.assertTrue(view.decision_valid)
        self.assertTrue(view.chain_verified)

        with self.assertRaises(ReceiptNotFoundError) as ctx:
            self.orch.lookup_receipt("req-does-not-exist")
        self.assertEqual(ctx.exception.code, "RECEIPT_NOT_FOUND")

    def test_rollback_marks_old_receipt_decision_invalid_without_second_conclusion(self) -> None:
        """After rollback the old request id still resolves to its one receipt, flagged invalid."""
        self.orch.publish_lexicon_file(SAMPLE_V2)
        first = self._rewrite(
            request_id="req-rollback-001",
            query="右美沙芬 15mg",
            at="2026-12-18T00:00:00Z",
        )
        canary_version = first.lexicon["version_id"]
        self.assertEqual(canary_version, "lex-2026.12.15-v2-canary")

        self.orch.rollback_and_reconcile(
            channel="app_search",
            target_version_id="lex-2026.12.01-v1",
            reason="withdraw canary",
            extend_effective_to="2026-12-31T00:00:00Z",
            replay_timestamp="2026-12-18T00:00:00Z",
        )

        # The old request id cannot produce a new conclusion: replay returns the original receipt.
        replay = self._rewrite(
            request_id="req-rollback-001",
            query="右美沙芬 15mg",
            at="2026-12-18T00:00:00Z",
        )
        self.assertEqual(replay.receipt.receipt_id, first.receipt.receipt_id)
        self.assertEqual(replay.lexicon["version_id"], canary_version)

        view = self.orch.lookup_receipt("req-rollback-001")
        self.assertEqual(view.lexicon_status, "ROLLED_BACK")
        self.assertFalse(view.decision_valid)
        self.assertTrue(view.chain_verified)

        ok, total = self.orch.verify_audit_chain()
        self.assertTrue(ok)
        self.assertEqual(total, 1)

    def test_new_request_after_rollback_never_lands_on_withdrawn_version(self) -> None:
        """A brand-new request id after rollback resolves only to ACTIVE dictionary versions."""
        self.orch.publish_lexicon_file(SAMPLE_V2)
        self._rewrite(
            request_id="req-pre-rb",
            query="右美沙芬 15mg",
            at="2026-12-18T00:00:00Z",
        )
        self.orch.rollback_and_reconcile(
            channel="app_search",
            target_version_id="lex-2026.12.01-v1",
            reason="withdraw canary",
            extend_effective_to="2026-12-31T00:00:00Z",
        )

        fresh = self._rewrite(
            request_id="req-post-rb",
            query="右美沙芬 15mg",
            at="2026-12-18T00:00:00Z",
        )
        self.assertEqual(fresh.lexicon["version_id"], "lex-2026.12.01-v1")
        self.assertEqual(fresh.receipt.lexicon_version_id, "lex-2026.12.01-v1")
        self.assertNotEqual(fresh.receipt.receipt_id, "req-pre-rb")

        # Two distinct request ids -> two receipts, each independently chain-verifiable.
        ok, total = self.orch.verify_audit_chain()
        self.assertTrue(ok)
        self.assertEqual(total, 2)

    def test_replayed_outcome_is_served_from_snapshot_not_recomputed(self) -> None:
        """Replay content is byte-identical to the first outcome via the persisted snapshot."""
        first = self._rewrite(request_id="req-snapshot-001", query="芬必得布洛芬缓释胶囊300mg")
        stored = self.orch.get_receipt_snapshot("req-snapshot-001")
        self.assertIsNotNone(stored)
        self.assertEqual(stored["receipt"]["receipt_id"], first.receipt.receipt_id)

        replay = self._rewrite(request_id="req-snapshot-001", query="芬必得布洛芬缓释胶囊300mg")
        self.assertEqual(replay.to_dict()["query_tree"], first.to_dict()["query_tree"])
        self.assertEqual(replay.to_dict()["highlights"], first.to_dict()["highlights"])


if __name__ == "__main__":
    unittest.main()
