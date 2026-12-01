"""Verify the same contracts served by uvicorn, using an isolated registry and queue."""

import os
from pathlib import Path
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from app.dispatch_feature import (
    Delivery,
    HandoverOrder,
    Lease,
    Receipt,
    acknowledge,
    claim,
    enqueue,
    handover,
    job_credential,
    job_detail,
    job_leases,
    jobs,
    renew,
)
from app.intake_fields import PAYLOADS
from app.services import service_for
from fastapi import HTTPException
from pydantic import ValidationError


class ScenarioCase(unittest.TestCase):
    """Shared fixture: an isolated queue and registry, plus helpers."""

    LEASE_SECONDS = 0.15

    def setUp(self):
        temp = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(
            patch.dict(
                os.environ,
                {
                    "DISPATCH_DB": str(Path(temp) / "deliveries.db"),
                    "WORKBENCH_DB": str(Path(temp) / "workbench.db"),
                    "DISPATCH_LEASE_SECONDS": str(self.LEASE_SECONDS),
                },
            )
        )

    def expire(self):
        time.sleep(self.LEASE_SECONDS + 0.05)


class DispatchTests(ScenarioCase):
    def test_acknowledgement_and_replay(self):
        delivery = Delivery(reference="example", message="检查回执")
        original = enqueue(delivery)
        lease = claim(Lease(worker="one"))
        self.assertEqual(lease["id"], original["id"])
        with self.assertRaises(HTTPException) as error:
            acknowledge(original["id"], Receipt(token="stale"))
        self.assertEqual(error.exception.status_code, 409)
        acknowledge(original["id"], Receipt(token=lease["token"]))
        self.assertEqual(enqueue(delivery)["state"], "已完成")
        self.assertEqual(len(jobs()), 1)


class ExpiredLeaseTests(ScenarioCase):
    def setUp(self):
        super().setUp()
        self.delivery = enqueue(Delivery(reference="Q9", message="发送排期"))
        self.lease = claim(Lease(worker="N1", reference="Q9"))

    def test_expired_lease_leaves_queue_but_stays_in_history(self):
        self.expire()
        listed = jobs()[0]
        self.assertEqual(listed["state"], "待领取")
        self.assertIsNone(listed["worker"])
        self.assertIsNone(listed["eligible_worker"])
        self.assertEqual(listed["previous_worker"], "N1")

        detail = job_detail(self.delivery["id"])
        self.assertIsNone(detail["job"]["worker"])
        self.assertEqual(detail["previous_worker"], "N1")
        self.assertEqual(detail["history"][0]["worker"], "N1")
        self.assertEqual(detail["history"][0]["status"], "已过期")

        record = service_for("claim").list_entries(size=50)[0]
        self.assertTrue(any(row["执行节点"] == "N1" for row in record))
        expired = next(row for row in record if row["执行节点"] == "N1")
        self.assertEqual(expired["租约状态"], "已过期")
        self.assertTrue(expired["过期责任凭证"])

    def test_expired_credential_is_readable_and_single_use(self):
        self.expire()
        credential = job_credential(self.delivery["id"])
        self.assertTrue(credential["usable"])
        self.assertEqual(credential["previous_worker"], "N1")
        self.assertTrue(credential["credential"].startswith("exp-"))

        result = handover(
            self.delivery["id"],
            HandoverOrder(to_worker="N3", from_worker="N1"),
        )
        self.assertTrue(result["ok"])
        self.assertEqual(result["current_worker"], "N3")
        self.assertEqual(result["previous_worker"], "N1")

        # The consumed credential cannot be redeemed a second time.
        with self.assertRaises(HTTPException) as error:
            handover(
                self.delivery["id"],
                HandoverOrder(
                    to_worker="N4", from_worker="N1", credential=credential["credential"]
                ),
            )
        self.assertEqual(error.exception.status_code, 409)
        self.assertEqual(job_detail(self.delivery["id"])["job"]["worker"], "N3")

    def test_renewal_and_handover_race_has_one_winner(self):
        self.expire()
        credential = job_credential(self.delivery["id"])["credential"]
        outcomes = {}
        gate = threading.Event()

        def do_renew():
            gate.wait()
            try:
                outcomes["renew"] = renew(self.delivery["id"], Lease(worker="N2"))
            except HTTPException as error:
                outcomes["renew_error"] = error

        def do_handover():
            gate.wait()
            try:
                outcomes["handover"] = handover(
                    self.delivery["id"],
                    HandoverOrder(
                        to_worker="N3", from_worker="N1", credential=credential
                    ),
                )
            except HTTPException as error:
                outcomes["handover_error"] = error

        threads = [threading.Thread(target=do_renew), threading.Thread(target=do_handover)]
        for thread in threads:
            thread.start()
        gate.set()
        for thread in threads:
            thread.join()

        # Either side may commit first; the other one must be refused, so the
        # queue never hands out two actionable leases at once.
        self.assertTrue(
            ("renew" in outcomes) ^ ("handover" in outcomes),
            outcomes,
        )
        if "renew" in outcomes:
            self.assertEqual(outcomes["handover_error"].status_code, 409)
            winner_worker = "N2"
        else:
            self.assertEqual(outcomes["renew_error"].status_code, 409)
            winner_worker = "N3"

        active = [
            lease for lease in job_detail(self.delivery["id"])["history"]
            if lease["status"] == "有效"
        ]
        self.assertEqual(len(active), 1)
        self.assertEqual(active[0]["worker"], winner_worker)
        self.assertEqual(job_detail(self.delivery["id"])["job"]["worker"], winner_worker)
        self.assertIsNone(job_detail(self.delivery["id"])["credential"])

    def test_late_token_cannot_end_new_lease(self):
        old_token = self.lease["token"]
        self.expire()
        new = renew(self.delivery["id"], Lease(worker="N2"))
        with self.assertRaises(HTTPException) as error:
            acknowledge(self.delivery["id"], Receipt(token=old_token))
        self.assertEqual(error.exception.status_code, 409)
        self.assertEqual(job_detail(self.delivery["id"])["job"]["state"], "执行中")
        # The valid holder can still finish.
        acknowledge(self.delivery["id"], Receipt(token=new["token"]))
        final = job_detail(self.delivery["id"])
        self.assertEqual(final["job"]["completed_by"], "N2")
        self.assertEqual(
            [row["worker"] for row in final["history"] if row["status"] == "已完成"],
            ["N2"],
        )

    def test_ack_after_handover_keeps_single_completer(self):
        old_token = self.lease["token"]
        self.expire()
        result = handover(
            self.delivery["id"], HandoverOrder(to_worker="N3", from_worker="N1")
        )
        new_token = result["token"]
        with self.assertRaises(HTTPException) as error:
            acknowledge(self.delivery["id"], Receipt(token=old_token))
        self.assertEqual(error.exception.status_code, 409)
        acknowledge(self.delivery["id"], Receipt(token=new_token))
        with self.assertRaises(HTTPException) as replay:
            acknowledge(self.delivery["id"], Receipt(token=new_token))
        self.assertEqual(replay.exception.status_code, 409)
        final = job_detail(self.delivery["id"])
        self.assertEqual(final["job"]["completed_by"], "N3")
        self.assertEqual(
            [row["worker"] for row in final["history"] if row["status"] == "已完成"],
            ["N3"],
        )


class HandoverRecordTests(ScenarioCase):
    def test_handover_module_reads_credential_and_records_responsibility(self):
        delivery = enqueue(Delivery(reference="Q9", message="发送排期"))
        lease = claim(Lease(worker="N1", reference="Q9"))
        self.expire()

        service = service_for("handover")
        entry, missing = service.create_entry(
            {"交出节点": "N1", "接手节点": "N3", "生效时刻": "now", "登记编号": "Q9"}
        )
        self.assertEqual(missing, [])
        linked = service.get_entry(entry["id"])
        self.assertEqual(linked["投递编号"], "Q9")
        self.assertEqual(linked["previous_worker"], "N1")
        self.assertTrue(linked["credential_usable"])

        completed, message = service.run_action(entry["id"], "完成交接")
        self.assertEqual(completed["status"], "已确认")
        self.assertEqual(completed["current_worker"], "N3")
        self.assertEqual(completed["eligible_worker"], "N3")
        self.assertEqual(completed["previous_worker"], "N1")
        self.assertTrue(completed["handover"]["granted"])

        with self.assertRaises(HTTPException):
            acknowledge(delivery["id"], Receipt(token=lease["token"]))

        detail = job_detail(delivery["id"])
        self.assertEqual(detail["job"]["worker"], "N3")
        self.assertEqual(
            [row["worker"] for row in detail["history"]],
            ["N1", "N3"],
        )
        claim_rows = service_for("claim").list_entries(size=50)[0]
        self.assertEqual(
            {row["执行节点"]: row["租约状态"] for row in claim_rows if row.get("job_id")},
            {"N1": "已过期", "N3": "有效"},
        )


class ContractTests(unittest.TestCase):
    def test_field_contracts_match_openapi(self):
        for key, model in PAYLOADS.items():
            with self.subTest(key=key):
                schema = model.model_json_schema()
                values = {field: "记录" for field in schema["required"]}
                self.assertEqual(
                    model(**values).model_dump(by_alias=True, exclude_none=True), values
                )
                with self.assertRaises(ValidationError):
                    model(**(values | {"未知字段": "无效"}))
                with self.assertRaises(ValidationError):
                    model()

