"""v2.0 → v2.1 claim-round migration contracts."""

import os
from pathlib import Path
import sqlite3
import tempfile
import time
import unittest
from unittest.mock import patch

from app.dispatch_feature import (
    Delivery,
    Lease,
    Receipt,
    Reopen,
    RoundReceipt,
    RoundSupply,
    Supply,
    acknowledge,
    acknowledge_round,
    claim,
    claim_next,
    claim_round,
    enqueue,
    legacy_case,
    reopen,
    reopen_case,
    round_case,
    supplement,
    supplement_round,
)
from fastapi import HTTPException


class MigrationTests(unittest.TestCase):
    def setUp(self):
        temp = self.enterContext(tempfile.TemporaryDirectory())
        self.path = Path(temp) / "dispatch.db"
        self.enterContext(patch.dict(os.environ, {"DISPATCH_DB": str(self.path)}))
        self.job = enqueue(Delivery(reference="TASK-LEGACY-1", message="旧班完成"))

    def raw(self):
        conn = sqlite3.connect(self.path)
        conn.row_factory = sqlite3.Row
        return conn

    def seed_legacy(self, **columns):
        """Write a row exactly as the v2.0 binary would have persisted it."""
        conn = self.raw()
        with conn:
            conn.execute(
                "UPDATE deliveries SET worker=?, token=?, expires=?, done=? WHERE id=?",
                (
                    columns.get("worker"),
                    columns.get("token"),
                    columns.get("expires"),
                    columns.get("done", 0),
                    self.job["id"],
                ),
            )
        conn.close()

    # ------------------------------------------------------------ adoption

    def test_legacy_delivery_keeps_task_number_and_replays_closure(self):
        # v2.0 completed and persisted, but the response was lost in the cut.
        self.seed_legacy(worker="node-01", token="legacy-token", expires=time.time(),
                         done=1)
        replay = acknowledge(self.job["id"], Receipt(token="legacy-token"))
        self.assertTrue(replay["replayed"])
        self.assertEqual(replay["task_id"], self.job["id"])
        self.assertEqual(replay["reference"], "TASK-LEGACY-1")
        self.assertEqual(replay["round_no"], 1)
        self.assertEqual(replay["protocol"], "v2.0")
        case = legacy_case(self.job["id"])
        self.assertEqual(case["effective_completion"]["round_id"], replay["round_id"])
        # No duplicate closure.
        self.assertEqual(
            sum(len(r["completion"] and [1] or []) for r in case["rounds"]), 1
        )

    def test_adoption_is_idempotent_across_reopenings(self):
        self.seed_legacy(worker="node-01", token="legacy-token",
                         expires=time.time(), done=1)
        acknowledge(self.job["id"], Receipt(token="legacy-token"))
        acknowledge(self.job["id"], Receipt(token="legacy-token"))
        case = legacy_case(self.job["id"])
        self.assertEqual(len(case["rounds"]), 1)
        conn = self.raw()
        count = conn.execute("SELECT COUNT(*) FROM round_receipts").fetchone()[0]
        conn.close()
        self.assertEqual(count, 1)

    def test_open_legacy_lease_is_adopted_not_lost(self):
        self.seed_legacy(worker="node-01", token="legacy-token",
                         expires=time.time() + 10, done=0)
        # The live v2.0 claim is adopted as round 1; v2.1 reads it but does
        # not steal it while the lease is live.
        case = legacy_case(self.job["id"])
        self.assertEqual(case["state"], "执行中")
        self.assertEqual(case["rounds"][0]["round_no"], 1)
        self.assertEqual(case["rounds"][0]["ingress"], "v2.0")
        with self.assertRaises(HTTPException):
            claim_round(self.job["id"], Lease(worker="node-new"))
        closed = acknowledge(self.job["id"], Receipt(token="legacy-token"))
        self.assertEqual(closed["round_id"], case["rounds"][0]["round_id"])

    # ------------------------------------------------ old round vs new round

    def test_identical_completion_in_next_round_is_a_new_fact(self):
        first = claim(Lease(worker="station-a"))
        closed = acknowledge(self.job["id"], Receipt(token=first["token"],
                                                     signature="SAME-SIG"))
        reopen("TASK-LEGACY-1", Reopen(operator="站长"))
        second = claim_round(self.job["id"], Lease(worker="station-b"))
        again = acknowledge_round(
            self.job["id"],
            RoundReceipt(round_id=second["round_id"], token=second["token"],
                         signature="SAME-SIG"),
        )
        self.assertNotEqual(closed["round_id"], again["round_id"])
        self.assertFalse(again["replayed"])
        case = reopen_case("TASK-LEGACY-1")
        # The effective closure is the actually effective, latest round.
        self.assertEqual(case["effective_completion"]["round_id"],
                         again["round_id"])
        self.assertEqual(len(case["rounds"]), 2)

    def test_new_round_starts_empty_after_reopen(self):
        first = claim(Lease(worker="station-a"))
        supplement(self.job["id"], Supply(token=first["token"], content="旧轮补件"))
        acknowledge(self.job["id"], Receipt(token=first["token"]))
        reopen("TASK-LEGACY-1", Reopen(operator="站长"))
        second = claim_round(self.job["id"], Lease(worker="station-b"))
        case = reopen_case("TASK-LEGACY-1")
        # The new round is numbered after the completed one and starts empty.
        self.assertEqual(case["rounds"][-1]["round_id"], second["round_id"])
        self.assertEqual(case["rounds"][-1]["supplements"], [])
        # Old material stays attached to the old round only.
        self.assertEqual(len(case["rounds"][0]["supplements"]), 1)

    def test_other_site_round_is_separate(self):
        first = claim(Lease(worker="station-a"))
        acknowledge(self.job["id"], Receipt(token=first["token"]))
        reopen("TASK-LEGACY-1", Reopen(operator="站长"))
        second = claim_round(self.job["id"], Lease(worker="station-b"))
        supplement_round(
            self.job["id"],
            RoundSupply(round_id=second["round_id"], token=second["token"],
                        content="站点B材料"),
        )
        # A third site claims its own round once the second one is done.
        acknowledge_round(
            self.job["id"],
            RoundReceipt(round_id=second["round_id"], token=second["token"]),
        )
        third = claim_round(self.job["id"], Lease(worker="station-c"))
        self.assertNotEqual(first["round_id"], second["round_id"])
        self.assertNotEqual(second["round_id"], third["round_id"])
        case = legacy_case(self.job["id"])
        self.assertEqual([r["site"] for r in case["rounds"]],
                         ["station-a", "station-b", "station-c"])
        # Site B's material only lives in site B's round.
        self.assertEqual(len(case["rounds"][1]["supplements"]), 1)
        self.assertEqual(len(case["rounds"][2]["supplements"]), 0)

    # ------------------------------------------------------- cut-over guard

    def test_legacy_first_owns_its_round(self):
        first = claim(Lease(worker="node-01"))       # v2.0 claimed first
        with self.assertRaises(HTTPException) as error:
            acknowledge_round(
                self.job["id"],
                RoundReceipt(round_id=first["round_id"], token=first["token"],
                             signature="S"),
            )
        self.assertEqual(error.exception.status_code, 409)
        # v2.1 may still read the case.
        case = round_case(self.job["id"])
        self.assertEqual(case["state"], "执行中")
        # v2.0 closes its own round.
        closed = acknowledge(self.job["id"], Receipt(token=first["token"]))
        self.assertEqual(closed["round_id"], first["round_id"])

    def test_v21_first_signs_then_legacy_reads_only(self):
        first = claim_round(self.job["id"], Lease(worker="node-02"))
        with self.assertRaises(HTTPException) as error:
            acknowledge(self.job["id"], Receipt(token=first["token"]))
        self.assertEqual(error.exception.status_code, 409)
        self.assertEqual(legacy_case(self.job["id"])["state"], "执行中")
        closed = acknowledge_round(
            self.job["id"],
            RoundReceipt(round_id=first["round_id"], token=first["token"],
                         signature="NEW-SIG"),
        )
        self.assertEqual(closed["protocol"], "v2.1")
        # After confirmation the legacy entry point is read-only replay.
        replay = acknowledge(self.job["id"], Receipt(token=first["token"]))
        self.assertTrue(replay["replayed"])
        self.assertEqual(replay["round_id"], first["round_id"])

    # ------------------------------------------------------ supplements

    def test_supplement_through_both_versions_folds_into_one_fact(self):
        first = claim(Lease(worker="node-01"))
        # Rollback: v2.0 entry receives the supplement ...
        one = supplement(self.job["id"], Supply(token=first["token"],
                                                content="附件A"))
        # ... then v2.1 receives the same supplement for the same round.
        two = supplement_round(
            self.job["id"],
            RoundSupply(round_id=first["round_id"], token=first["token"],
                        content="附件A", signature="SIG-A"),
        )
        self.assertEqual(two["receipt_id"], one["receipt_id"])
        self.assertTrue(two["deduped"])
        self.assertEqual(sorted(two["ingests"]), ["v2.0", "v2.1"])
        self.assertEqual(two["signature"], "SIG-A")

    def test_supplement_in_new_round_survives_identical_old_text(self):
        first = claim(Lease(worker="node-01"))
        old = supplement(self.job["id"], Supply(token=first["token"],
                                                content="复检报告"))
        acknowledge(self.job["id"], Receipt(token=first["token"]))
        reopen("TASK-LEGACY-1", Reopen(operator="站长"))
        second = claim_round(self.job["id"], Lease(worker="station-b"))
        new = supplement_round(
            self.job["id"],
            RoundSupply(round_id=second["round_id"], token=second["token"],
                        content="复检报告", signature="SIG-B"),
        )
        self.assertNotEqual(new["receipt_id"], old["receipt_id"])
        self.assertEqual(new["round_id"], second["round_id"])
        case = reopen_case("TASK-LEGACY-1")
        self.assertEqual(len(case["rounds"][0]["supplements"]), 1)
        self.assertEqual(len(case["rounds"][-1]["supplements"]), 1)

    # ------------------------------------------- recovery and rollback

    def test_unconfirmed_submission_survives_restart(self):
        first = claim_round(self.job["id"], Lease(worker="node-02"))
        supplement_round(
            self.job["id"],
            RoundSupply(round_id=first["round_id"], token=first["token"],
                        content="现场照片"),
        )
        # Simulate downtime past the lease; the same token is re-presented.
        conn = self.raw()
        with conn:
            conn.execute(
                "UPDATE claim_rounds SET lease_until=? WHERE id=?",
                (time.time() - 5, first["round_id"]),
            )
        conn.close()
        closed = acknowledge_round(
            self.job["id"],
            RoundReceipt(round_id=first["round_id"], token=first["token"]),
        )
        self.assertFalse(closed["replayed"])
        case = reopen_case("TASK-LEGACY-1")
        self.assertEqual(len(case["rounds"][0]["supplements"]), 1)

    def test_legacy_rollback_closure_does_not_resurrect(self):
        first = claim_round(self.job["id"], Lease(worker="node-02"))
        # A rolled-back v2.0 binary closes the delivery without rounds.
        self.seed_legacy(worker="node-02", token=first["token"],
                         expires=time.time(), done=1)
        case = legacy_case(self.job["id"])
        self.assertEqual(case["state"], "已完成")
        self.assertIsNotNone(case["effective_completion"])
        self.assertEqual(len(case["rounds"]), 1)
        # Not claimable again, and not closed twice.
        with self.assertRaises(HTTPException):
            claim_next(Lease(worker="node-03"))
        self.assertEqual(len(legacy_case(self.job["id"])["rounds"]), 1)

    def test_v21_closure_is_visible_to_rolled_back_v20(self):
        first = claim_round(self.job["id"], Lease(worker="node-02"))
        acknowledge_round(
            self.job["id"],
            RoundReceipt(round_id=first["round_id"], token=first["token"]),
        )
        conn = self.raw()
        with conn:
            conn.execute("UPDATE deliveries SET done=0, worker=NULL, token=NULL, "
                         "expires=NULL WHERE id=?", (self.job["id"],))
        conn.close()
        # Re-open the v2.0 binary view: _migrate reconciles the divergence.
        case = legacy_case(self.job["id"])
        self.assertEqual(case["state"], "已完成")
        self.assertEqual(len(case["rounds"]), 1)
        self.assertIsNotNone(case["effective_completion"])

    def test_station_reopen_returns_closure_and_leaves_old_supplements(self):
        first = claim_round(self.job["id"], Lease(worker="node-02"))
        supplement_round(
            self.job["id"],
            RoundSupply(round_id=first["round_id"], token=first["token"],
                        content="派出所证明", signature="SUP-1"),
        )
        acknowledge_round(
            self.job["id"],
            RoundReceipt(round_id=first["round_id"], token=first["token"],
                         signature="DONE-1", summary="办结摘要"),
        )
        result = reopen("TASK-LEGACY-1", Reopen(operator="站长", note="重核"))
        # The station master gets the actually effective closure + material.
        self.assertEqual(result["effective_completion"]["signature"], "DONE-1")
        self.assertEqual(result["effective_completion"]["summary"], "办结摘要")
        self.assertEqual([s["signature"] for s in result["effective_supplements"]],
                         ["SUP-1"])
        self.assertEqual(result["rounds"][0]["supplements"][0]["content"],
                         "派出所证明")
        self.assertTrue(result["claimable"])
        self.assertEqual(result["reopened_by"], "站长")
        # The old closure does not vanish from the case file.
        again = reopen_case("TASK-LEGACY-1")
        self.assertEqual(again["effective_completion"]["signature"], "DONE-1")


if __name__ == "__main__":
    unittest.main()
