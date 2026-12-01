"""节点交接领域服务。

交班不只是改一条交接记录的状态：它要凭「过期责任凭证」把一条投递的执行归属
从上一任节点交给备用节点。这里把交接记录的字段（交出节点/接手节点/生效时刻）
映射到投递队列的原子交班事务，并在记录上保留上一任责任、凭证状态与当前唯一
可确认的执行节点，供值班人核对。
"""
from __future__ import annotations

from typing import Any

from app.dispatch_feature import (
    credential_by_reference,
    handover_for_reference,
    handover_view_by_id,
    handovers as dispatch_handovers,
    resolve_reference,
    snapshot_by_reference,
)
from app.services.base import BaseModuleService
from app.store import store

HANDOVER_FIELD = "登记编号"
FALLBACK_REFERENCE_FIELDS = ["投递编号", "关联投递", "业务编号", "附注"]


class HandoverService(BaseModuleService):
    MODULE = "handover"
    ENTITY = "节点交接"
    OPERATION_TERM = "完成交接"
    ACTION_HOLD = None
    LIST_FIELDS = ["交出节点", "接手节点", "生效时刻", "登记编号", "负责人", "生效版本", "附注"]
    REQUIRED_FIELDS = ["交出节点", "接手节点", "生效时刻"]
    STATUS_ORDER = ["草稿", "待确认", "已确认", "已撤回"]
    ACTION_RULES = {"完成交接": "已确认", "提交确认": "待确认", "撤回记录": "已撤回"}
    NEGATIVE_ACTIONS = ["撤回记录"]

    # ------------------------------------------------------------------
    # reference binding
    # ------------------------------------------------------------------

    @staticmethod
    def _values(entry: dict[str, Any]) -> list[Any]:
        return [entry.get(field) for field in (HANDOVER_FIELD, *FALLBACK_REFERENCE_FIELDS)]

    def reference_for(self, entry: dict[str, Any]) -> str | None:
        resolved = entry.get("_reference")
        if resolved:
            return resolved
        return resolve_reference(self._values(entry))

    def _link(self, entry: dict[str, Any]) -> dict[str, Any]:
        dispatch = snapshot_by_reference(entry["_reference"])
        if dispatch is None:
            return entry
        job = dispatch["job"]
        entry["dispatch"] = dispatch
        entry["job_id"] = job["id"]
        entry["previous_worker"] = dispatch["previous_worker"]
        entry["current_worker"] = dispatch["current_worker"]
        entry["eligible_worker"] = dispatch["eligible_worker"]
        entry["credential_status"] = dispatch["credential_status"]
        entry["credential_reason"] = dispatch["credential_reason"]
        entry["credential_usable"] = dispatch["usable"]
        entry["handover_eligible"] = dispatch["handover_eligible"]
        entry["expired_credential"] = dispatch["credential"]
        entry["expired_responsibility"] = dispatch["expired_responsibility"]
        entry["responsibility_history"] = dispatch["history"]
        entry["historical_notes"] = dispatch["historical_notes"]
        entry["delivery_credential_usable"] = dispatch["usable"]
        if entry.get("handover_id"):
            transaction = handover_view_by_id(int(entry["handover_id"]))
            if transaction is not None:
                entry["handover"] = transaction
        return entry

    # ------------------------------------------------------------------
    # read model
    # ------------------------------------------------------------------

    def list_entries(self, **kwargs):
        rows, total = super().list_entries(**kwargs)
        prepared = []
        for row in rows:
            entry = dict(row)
            reference = self.reference_for(entry)
            if reference:
                entry["_reference"] = reference
                entry["投递编号"] = reference
                self._link(entry)
            prepared.append(entry)
        return prepared, total

    def get_entry(self, entry_id: int):
        entry = super().get_entry(entry_id)
        if entry is None:
            return None
        reference = self.reference_for(entry)
        if reference:
            entry["_reference"] = reference
            entry["投递编号"] = reference
            self._link(entry)
        return entry

    # ------------------------------------------------------------------
    # actions
    # ------------------------------------------------------------------

    def run_action(self, entry_id: int, action: str):
        if action not in ("完成交接", "提交确认", "撤回记录"):
            return super().run_action(entry_id, action)
        if action == "撤回记录":
            return super().run_action(entry_id, action)

        entry = self.get_entry(entry_id)
        if entry is None:
            return None, f"{self.ENTITY} {entry_id} 不存在或已归档"
        if entry.get("status") == "已确认":
            return None, f"{self.ENTITY} {entry_id} 已确认，不能重复交接"
        if entry.get("status") == "已撤回":
            return None, f"{self.ENTITY} {entry_id} 已撤回，不能再办理交接"
        reference = entry.get("_reference")
        if not reference:
            if action == "提交确认":
                return super().run_action(entry_id, action)
            return None, "交接记录未关联可交班的投递编号，无法完成交接"

        to_worker = str(entry.get("接手节点") or "").strip()
        from_worker = str(entry.get("交出节点") or "").strip()
        credential = entry.get("_credential") or entry.get("过期责任凭证")
        if isinstance(credential, str):
            credential = credential.strip() or None

        # submit / confirm guard: a handover cannot be confirmed while another
        # node already holds a valid renewal, or after the delivery is done.
        if action == "提交确认":
            with store.edit(self.MODULE):
                stored = store.find(self.MODULE, entry_id)
                if stored is None:
                    return None, f"{self.ENTITY} {entry_id} 不存在或已归档"
                if stored["status"] in ("已确认", "已撤回"):
                    return None, f"{self.ENTITY}已处于「{stored['status']}」，不能再提交"
                stored["status"] = "待确认"
                stored["pending"] = True
                stored["abnormal"] = False
            return self.get_entry(entry_id), f"{self.ENTITY}已提交确认"

        result, error = handover_for_reference(
            reference,
            to_worker=to_worker,
            from_worker=from_worker or None,
            credential=credential,
            entry_id=entry_id,
        )

        with store.edit(self.MODULE):
            stored = store.find(self.MODULE, entry_id)
            if stored is None:
                return None, f"{self.ENTITY} {entry_id} 不存在或已归档"
            stored["投递编号"] = reference
            stored["credential"] = (result or {}).get("credential")
            stored["expired_credential"] = (result or {}).get("credential")
            if error is None:
                stored["status"] = "已确认"
                stored["pending"] = False
                stored["abnormal"] = False
                stored["handover_id"] = result["handover_id"]
                stored["generation"] = result["generation"]
                stored["current_worker"] = result["current_worker"]
                stored["eligible_worker"] = result["eligible_worker"]
                stored["previous_worker"] = result["previous_worker"]
            else:
                # The delivery stays unassigned; keep the record pending so the
                # desk can replay it once a usable credential exists.
                stored["status"] = "待确认"
                stored["pending"] = True
                stored["abnormal"] = True
                stored["handover_error"] = error
                if result:
                    stored["handover_id"] = result.get("handover_id")

        entry = self.get_entry(entry_id)
        if entry is not None and entry.get("handover_id"):
            transaction = handover_view_by_id(int(entry["handover_id"]))
            if transaction is not None:
                entry["handover"] = transaction
                entry["credential_status"] = transaction.get("credential_status")
                entry["credential_usable"] = transaction.get("credential_usable")
                entry["credential_reason"] = transaction.get("credential_reason")
                entry["historical_notes"] = transaction.get("historical_notes")
        if error is not None:
            return entry, error
        return entry, f"{self.ENTITY}已{action}，执行归属已交给 {to_worker}"

    # ------------------------------------------------------------------
    # cross-module snapshot
    # ------------------------------------------------------------------

    def domain_snapshot(self) -> dict[str, Any]:
        snapshot = super().domain_snapshot()
        rows = store.rows(self.MODULE)
        bound = []
        for row in rows:
            reference = resolve_reference(self._values(row))
            if reference:
                bound.append(reference)
        snapshot["bound_references"] = sorted(set(bound))
        snapshot["dispatch_handovers"] = len(dispatch_handovers())
        return snapshot


def responsibility_credential(reference: str) -> dict[str, Any] | None:
    """Convenience helper: the expired responsibility credential for a delivery."""
    return credential_by_reference(reference)
