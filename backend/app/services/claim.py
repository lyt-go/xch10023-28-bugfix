"""租约记录领域服务。

租约记录不是一张静态台账：在库内登记的记录之外，它还读取投递队列里真实的租约
历史，把每一次领取、续领、交班和办结都列出来。过期的租约仍保留在历史中，并带
上「过期责任凭证」，值班人据此核对上一任应补的说明，以及当前谁持有唯一可确认
的租约。

凭证本身只能用于交班，不能用于完成回执；某条租约一旦被新的续领或交班替代，
它的凭证立即失效，只可回查。
"""
from __future__ import annotations

from typing import Any

from app.dispatch_feature import LEASE_ACTIVE, LEASE_COMPLETED, leases_overview
from app.services.base import BaseModuleService
from app.store import store

# Live lease rows are projections of the queue, not editable registry rows.
# Their ids live in a separate range so they never collide with seeded rows.
LEASE_ID_OFFSET = 1_000_000

STATUS_BY_LEASE = {
    "有效": "待确认",
    "已过期": "草稿",
    "已被替代": "已撤回",
    "已完成": "已确认",
}


class ClaimService(BaseModuleService):
    MODULE = "claim"
    ENTITY = "租约记录"
    OPERATION_TERM = "确认租约"
    ACTION_HOLD = None
    LIST_FIELDS = ["执行节点", "领取时刻", "到期时刻", "登记编号", "负责人", "生效版本", "附注"]
    REQUIRED_FIELDS = ["执行节点", "领取时刻", "到期时刻"]
    STATUS_ORDER = ["草稿", "待确认", "已确认", "已撤回"]
    ACTION_RULES = {"确认租约": "已确认", "提交确认": "待确认", "撤回记录": "已撤回"}
    NEGATIVE_ACTIONS = ["撤回记录"]

    # ------------------------------------------------------------------
    # read model
    # ------------------------------------------------------------------

    @staticmethod
    def _entry_for(lease: dict[str, Any], job: dict[str, Any]) -> dict[str, Any]:
        lease_state = lease["status"]
        status = STATUS_BY_LEASE.get(lease_state, "草稿")
        notes = list(lease.get("notes") or [])
        if lease_state == "已过期" and not notes:
            notes.append(
                "过期责任凭证可用，可凭此办理交班"
                if lease.get("credential_usable")
                else "过期责任凭证已失效，旧责任只可回查"
            )
        return {
            "id": LEASE_ID_OFFSET + lease["lease_id"],
            "status": status,
            "pending": status == "待确认",
            "abnormal": lease_state == "已过期",
            "执行节点": lease["worker"],
            "领取时刻": lease["acquired_at_label"],
            "到期时刻": lease["expires_at_label"],
            "登记编号": job.get("reference"),
            "负责人": lease["worker"],
            "生效版本": str(lease["generation"]),
            "附注": "；".join(notes) if notes else None,
            # -- lease-specific enrichment -------------------------------
            "租约状态": lease_state,
            "投递编号": job.get("reference"),
            "job_id": job.get("id"),
            "generation": lease["generation"],
            "lease_id": lease["lease_id"],
            "active": lease.get("active", False),
            "acquired_at": lease["acquired_at"],
            "expires_at": lease["expires_at"],
            "ended_at": lease["ended_at"],
            "end_reason": lease["end_reason"],
            "source": lease["source"],
            "credential": lease.get("credential"),
            "过期责任凭证": lease.get("credential"),
            "credential_usable": lease.get("credential_usable", False),
            "credential_status": lease.get("credential_status"),
            "credential_reason": lease.get("credential_reason"),
            "previous_worker": lease.get("previous_worker"),
            "current_worker": job.get("worker"),
            "eligible_worker": job.get("eligible_worker"),
            "historical_notes": lease.get("historical_notes") or [],
            "job_state": job.get("state"),
            "completed_by": job.get("completed_by"),
        }

    def _live_entries(self) -> list[dict[str, Any]]:
        return [
            self._entry_for(lease, job)
            for job in leases_overview()
            for lease in job.get("leases", [])
        ]

    def _registry_entries(self) -> list[dict[str, Any]]:
        return [dict(row) for row in store.rows(self.MODULE)]

    def _all_entries(self) -> list[dict[str, Any]]:
        return self._live_entries() + self._registry_entries()

    def list_entries(
        self,
        *,
        filters: dict[str, str] | None = None,
        keyword: str | None = None,
        status: str | None = None,
        page: int = 1,
        size: int = 20,
    ) -> tuple[list[dict[str, Any]], int]:
        rows = self._all_entries()
        for field, expected in (filters or {}).items():
            if field in self.LIST_FIELDS or field in ("投递编号", "租约状态"):
                rows = [
                    row for row in rows
                    if expected.casefold() in str(row.get(field, "")).casefold()
                ]
        if keyword and self.LIST_FIELDS:
            field = self.LIST_FIELDS[0]
            rows = [row for row in rows if keyword.casefold() in str(row.get(field, "")).casefold()]
        if status:
            rows = [row for row in rows if row.get("status") == status]
        total = len(rows)
        start = (page - 1) * size
        return rows[start:start + size], total

    def get_entry(self, entry_id: int) -> dict[str, Any] | None:
        if entry_id >= LEASE_ID_OFFSET:
            lease_id = entry_id - LEASE_ID_OFFSET
            for entry in self._live_entries():
                if entry["lease_id"] == lease_id:
                    return entry
            return None
        entry = store.find(self.MODULE, entry_id)
        return dict(entry) if entry is not None else None

    def run_action(self, entry_id: int, action: str):
        if entry_id >= LEASE_ID_OFFSET:
            entry = self.get_entry(entry_id)
            if entry is None:
                return None, f"{self.ENTITY} {entry_id} 不存在或已归档"
            return None, (
                "该租约记录由投递队列自动维护，"
                "请通过领取、续领、交班或完成回执办理"
            )
        return super().run_action(entry_id, action)

    # ------------------------------------------------------------------
    # snapshots
    # ------------------------------------------------------------------

    def domain_snapshot(self) -> dict[str, Any]:
        live = self._live_entries()
        rows = self._all_entries()
        by_status = {
            status: sum(1 for row in rows if row.get("status") == status)
            for status in self.STATUS_ORDER
        }
        return {
            "module": self.MODULE,
            "entity": self.ENTITY,
            "artifact": f"{self.ENTITY}状态记录",
            "count": len(rows),
            "by_status": by_status,
            "abnormal": sum(1 for row in rows if row.get("abnormal")),
            "active_leases": sum(1 for row in live if row.get("租约状态") == LEASE_ACTIVE),
            "completed_leases": sum(1 for row in live if row.get("租约状态") == LEASE_COMPLETED),
            "usable_credentials": sum(1 for row in live if row.get("credential_usable")),
        }


def lease_record(lease: dict[str, Any], job: dict[str, Any]) -> dict[str, Any]:
    """Reusable projection for callers that want one lease record."""
    return ClaimService._entry_for(lease, job)

