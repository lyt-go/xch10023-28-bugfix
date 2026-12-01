"""Durable handoff queue. Each acquisition, renewal, handover and acknowledgement
is one transaction.

The delivery row only describes the *current* responsibility. Every grant is also
written to a durable ``leases`` history, so that an expired delivery can be
handed over without losing who was responsible for the unfinished period.

Rules enforced here:

* an expired lease is settled lazily: the queue stops naming the old node as the
  current executor, while the lease history remains readable;
* a re-acquisition (renewal) and a handover race for the same delivery: the first
  transaction to commit wins, the other one gets HTTP 409, and never both;
* only the token of the *current* lease can acknowledge a delivery, so a late
  token from a previous holder cannot complete or end a newer lease;
* expiry produces an opaque "expired responsibility" credential which the
  handover desk can redeem exactly once; it is never an acknowledgement token.
"""

from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import sqlite3
import time
from typing import Any, Iterable
from uuid import uuid4

from fastapi import APIRouter, HTTPException
from pydantic import AliasChoices, BaseModel, ConfigDict, Field

router = APIRouter(prefix="/api/dispatch", tags=["投递"])

# The handover desk speaks its own paths (/api/handover, /api/handovers). They are
# registered before the generic /api/{module} resource router.
desk_router = APIRouter(prefix="/api", tags=["投递"])

# The original implementation hard-coded a 60 second lease. Keeping the value
# configurable makes expiry observable in tests without changing production.
DEFAULT_LEASE_SECONDS = 60.0
LEASE_ENV_KEYS = (
    "DISPATCH_LEASE_SECONDS",
    "DISPATCH_LEASE_TTL",
    "DISPATCH_LEASE_SECONDS_DEFAULT",
)

LEASE_ACTIVE = "有效"
LEASE_EXPIRED = "已过期"
LEASE_SUPERSEDED = "已被替代"
LEASE_COMPLETED = "已完成"

HANDOVER_DONE = "已交班"
HANDOVER_FAILED = "交班失败"


def _now() -> float:
    return time.time()


def lease_seconds() -> float:
    for key in LEASE_ENV_KEYS:
        raw = os.environ.get(key)
        if not raw:
            continue
        try:
            value = float(raw)
        except ValueError:
            continue
        if value > 0:
            return value
    return DEFAULT_LEASE_SECONDS


class Delivery(BaseModel):
    reference: str = Field(min_length=1, max_length=100, pattern=r"\S")
    message: str = Field(min_length=1, max_length=2000, pattern=r"\S")


class Lease(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    worker: str = Field(
        min_length=1, max_length=100, pattern=r"\S",
        validation_alias=AliasChoices("worker", "node", "执行节点", "节点"),
    )
    # A caller may narrow the acquisition to one delivery. The original
    # queue-wide claim (``{"worker": "..."}``) keeps working unchanged.
    reference: str | None = Field(
        default=None, max_length=100,
        validation_alias=AliasChoices("reference", "投递编号"),
    )
    job_id: int | None = Field(
        default=None, ge=1,
        validation_alias=AliasChoices("job_id", "id", "投递"),
    )
    # Present when a holder extends its own still-valid lease.
    token: str | None = Field(
        default=None, max_length=100,
        validation_alias=AliasChoices("token", "令牌", "回执令牌"),
    )


class Receipt(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    token: str = Field(
        min_length=1, max_length=100,
        validation_alias=AliasChoices("token", "令牌", "回执令牌"),
    )


class HandoverOrder(BaseModel):
    """A handover order for one delivery.

    The handover desk uses ``接手节点``/``to_worker`` for the backup node and may
    attach the ``过期责任凭证`` it read from the lease record. Without an explicit
    credential the single un-used expired credential of the latest lease is
    redeemed; either way redemption is single use and bound to the latest lease.
    """

    model_config = ConfigDict(populate_by_name=True, extra="ignore")

    to_worker: str = Field(
        min_length=1, max_length=100, pattern=r"\S",
        validation_alias=AliasChoices(
            "to_worker", "worker", "node", "target", "接手节点", "承接节点"
        ),
    )
    credential: str | None = Field(
        default=None, max_length=200,
        validation_alias=AliasChoices(
            "credential", "expired_credential", "凭证", "过期责任凭证", "交班凭证"
        ),
    )
    from_worker: str | None = Field(
        default=None, max_length=100,
        validation_alias=AliasChoices(
            "from_worker", "previous_worker", "交出节点", "上一任执行节点"
        ),
    )
    reference: str | None = Field(
        default=None, max_length=100,
        validation_alias=AliasChoices("reference", "投递编号"),
    )
    job_id: int | None = Field(
        default=None, ge=1,
        validation_alias=AliasChoices("job_id", "id", "投递"),
    )


@contextmanager
def database():
    path = Path(os.environ.get("DISPATCH_DB", "runtime/dispatch.sqlite3"))
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        with conn:
            _ensure_schema(conn)
            conn.execute("BEGIN IMMEDIATE")
            yield conn
    finally:
        conn.close()


def _ensure_schema(conn: sqlite3.Connection) -> None:
    conn.execute(
        "CREATE TABLE IF NOT EXISTS deliveries ("
        "id INTEGER PRIMARY KEY, reference TEXT UNIQUE NOT NULL, message TEXT NOT NULL, "
        "worker TEXT, token TEXT, expires REAL, done INTEGER NOT NULL DEFAULT 0)"
    )
    columns = {row[1] for row in conn.execute("PRAGMA table_info(deliveries)")}
    for name, ddl in (
        ("claimed_at", "REAL"),
        ("lease_seq", "INTEGER NOT NULL DEFAULT 0"),
        ("completed_by", "TEXT"),
        ("completed_token", "TEXT"),
    ):
        if name not in columns:
            conn.execute(f"ALTER TABLE deliveries ADD COLUMN {name} {ddl}")

    conn.execute(
        "CREATE TABLE IF NOT EXISTS leases ("
        "id INTEGER PRIMARY KEY, delivery_id INTEGER NOT NULL, generation INTEGER NOT NULL, "
        "worker TEXT NOT NULL, token TEXT UNIQUE NOT NULL, acquired_at REAL NOT NULL, "
        "expires_at REAL NOT NULL, ended_at REAL, status TEXT NOT NULL, "
        "end_reason TEXT, source TEXT, credential TEXT, "
        "credential_used INTEGER NOT NULL DEFAULT 0, invalidated_at REAL, "
        "UNIQUE(delivery_id, generation))"
    )
    conn.execute(
        "CREATE TABLE IF NOT EXISTS handovers ("
        "id INTEGER PRIMARY KEY, delivery_id INTEGER NOT NULL, reference TEXT, entry_id INTEGER, "
        "previous_worker TEXT, to_worker TEXT, credential TEXT, status TEXT NOT NULL, "
        "outcome TEXT, reason TEXT, created_at REAL NOT NULL, completed_at REAL, "
        "granted_token TEXT, generation INTEGER)"
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS leases_by_delivery ON leases(delivery_id, generation)"
    )


# ---------------------------------------------------------------------------
# lease helpers
# ---------------------------------------------------------------------------


def _new_credential() -> str:
    return "exp-" + uuid4().hex


def _settle(conn: sqlite3.Connection, now: float) -> None:
    """Expire leases whose time is up and clear the stale executor from the queue.

    The lease row is kept (and receives the expired-responsibility credential);
    only the *current* attribution on the delivery is cleared.
    """
    expired = conn.execute(
        "SELECT * FROM leases WHERE status=? AND expires_at<=?",
        (LEASE_ACTIVE, now),
    ).fetchall()
    for lease in expired:
        credential = lease["credential"] or _new_credential()
        conn.execute(
            "UPDATE leases SET status=?, ended_at=?, end_reason=?, credential=? "
            "WHERE id=? AND status=?",
            (LEASE_EXPIRED, lease["expires_at"], "租约到期", credential,
             lease["id"], LEASE_ACTIVE),
        )
        conn.execute(
            "UPDATE deliveries SET worker=NULL, token=NULL, expires=NULL "
            "WHERE id=? AND done=0 AND token=?",
            (lease["delivery_id"], lease["token"]),
        )


def _history(conn: sqlite3.Connection, delivery_id: int) -> list[sqlite3.Row]:
    return conn.execute(
        "SELECT * FROM leases WHERE delivery_id=? ORDER BY generation",
        (delivery_id,),
    ).fetchall()


def _latest_lease(conn: sqlite3.Connection, delivery_id: int) -> sqlite3.Row | None:
    rows = _history(conn, delivery_id)
    return rows[-1] if rows else None


def _active_lease(conn: sqlite3.Connection, delivery_id: int, now: float) -> sqlite3.Row | None:
    latest = _latest_lease(conn, delivery_id)
    if latest is not None and latest["status"] == LEASE_ACTIVE and latest["expires_at"] > now:
        return latest
    return None


def _invalidate_credential(conn: sqlite3.Connection, lease: sqlite3.Row, now: float) -> None:
    if lease["credential"] and not lease["credential_used"]:
        conn.execute(
            "UPDATE leases SET credential_used=1, invalidated_at=? WHERE id=?",
            (now, lease["id"]),
        )


def _grant(
    conn: sqlite3.Connection,
    delivery_id: int,
    worker: str,
    now: float,
    reason: str,
    source: str,
) -> dict[str, Any]:
    latest = _latest_lease(conn, delivery_id)
    generation = (latest["generation"] if latest else 0) + 1
    if latest is not None:
        if latest["status"] == LEASE_ACTIVE:
            conn.execute(
                "UPDATE leases SET status=?, ended_at=?, end_reason=?, invalidated_at=? "
                "WHERE id=?",
                (LEASE_SUPERSEDED, now, reason, now, latest["id"]),
            )
        # Any earlier responsibility is now read-only: its expiry credential
        # can no longer be redeemed for a handover.
        _invalidate_credential(conn, latest, now)
    token = uuid4().hex
    expires = now + lease_seconds()
    cursor = conn.execute(
        "INSERT INTO leases(delivery_id, generation, worker, token, acquired_at, "
        "expires_at, status, source) VALUES (?,?,?,?,?,?,?,?)",
        (delivery_id, generation, worker, token, now, expires, LEASE_ACTIVE, source),
    )
    conn.execute(
        "UPDATE deliveries SET worker=?, token=?, expires=?, claimed_at=?, lease_seq=? "
        "WHERE id=?",
        (worker, token, expires, now, generation, delivery_id),
    )
    return dict(
        lease_id=cursor.lastrowid,
        generation=generation,
        worker=worker,
        token=token,
        expires=expires,
        source=source,
    )


def _extend(conn: sqlite3.Connection, lease: sqlite3.Row, now: float) -> dict[str, Any]:
    expires = now + lease_seconds()
    conn.execute("UPDATE leases SET expires_at=? WHERE id=?", (expires, lease["id"]))
    conn.execute(
        "UPDATE deliveries SET expires=? WHERE id=? AND token=? AND done=0",
        (expires, lease["delivery_id"], lease["token"]),
    )
    return dict(
        lease_id=lease["id"],
        generation=lease["generation"],
        worker=lease["worker"],
        token=lease["token"],
        expires=expires,
        extended=True,
        source=lease["source"],
    )


def _lease_view(lease: sqlite3.Row, active_id: int | None = None) -> dict[str, Any]:
    return dict(
        lease_id=lease["id"],
        generation=lease["generation"],
        worker=lease["worker"],
        acquired_at=lease["acquired_at"],
        acquired_at_label=_iso(lease["acquired_at"]),
        expires_at=lease["expires_at"],
        expires_at_label=_iso(lease["expires_at"]),
        ended_at=lease["ended_at"],
        ended_at_label=_iso(lease["ended_at"]),
        status=lease["status"],
        end_reason=lease["end_reason"],
        source=lease["source"],
        active=lease["id"] == active_id,
        credential=lease["credential"],
        credential_used=bool(lease["credential_used"]),
        invalidated_at=lease["invalidated_at"],
        credential_usable=False,
        credential_status="历史责任，只可回查",
        credential_reason=None,
        previous_worker=None,
        historical_notes=[],
        notes=[],
    )


def _iso(timestamp: float | None) -> str | None:
    if timestamp is None:
        return None
    return datetime.fromtimestamp(timestamp, tz=timezone.utc).isoformat()


def _snapshot(conn: sqlite3.Connection, row: sqlite3.Row, now: float) -> dict[str, Any]:
    """Full responsibility view: current holder, expired responsibility, history."""
    done = bool(row["done"])
    history = _history(conn, row["id"])
    latest = history[-1] if history else None
    active = None
    if not done and latest is not None and latest["status"] == LEASE_ACTIVE and latest["expires_at"] > now:
        active = latest

    if done:
        worker = row["completed_by"] or row["worker"]
        state = "已完成"
    elif active is not None:
        worker = active["worker"]
        state = "执行中"
    else:
        worker = None
        state = "待领取"

    previous = None
    for lease in reversed(history):
        if lease["worker"] != worker:
            previous = lease
            break

    # Which lease (if any) owns the redeemable expired-responsibility credential.
    credential_owner: sqlite3.Row | None = None
    credential_reason: str | None = None
    if latest is not None and latest["status"] == LEASE_EXPIRED and latest["credential"]:
        if done:
            credential_reason = "投递已办结，过期责任只可回查"
        elif active is not None:
            credential_reason = f"已有新的有效续领（{active['worker']}），旧责任只可回查"
        elif latest["credential_used"] or latest["invalidated_at"] is not None:
            credential_reason = "过期责任凭证已使用或已失效，旧责任只可回查"
        else:
            credential_owner = latest
    credential = credential_owner["credential"] if credential_owner is not None else None
    usable = credential_owner is not None

    if credential_owner is not None:
        credential_status = "可用"
    elif latest is not None and latest["status"] == LEASE_ACTIVE:
        credential_status = "租约仍在有效期内"
        credential_reason = credential_reason or "当前没有过期的执行责任"
    elif latest is not None and latest["status"] == LEASE_EXPIRED:
        credential_status = "已失效"
    elif latest is not None and latest["status"] == LEASE_COMPLETED:
        credential_status = "投递已办结"
    elif latest is not None and latest["status"] == LEASE_SUPERSEDED:
        credential_status = "已被替代"
    else:
        credential_status = "不存在过期责任"

    notes: list[str] = []
    if latest is not None and latest["status"] == LEASE_EXPIRED:
        subject = latest["worker"]
        notes.append(
            f"{subject} 的租约于 {_iso(latest['expires_at'])} 到期，投递尚未办结，"
            "需补充该段历史的交接说明"
        )
    for lease in history[:-1]:
        if lease["status"] in (LEASE_EXPIRED, LEASE_SUPERSEDED):
            detail = lease["end_reason"] or lease["status"]
            notes.append(
                f"第 {lease['generation']} 任 {lease['worker']} 以「{detail}」结束，只可回查"
            )
    if done and row["completed_by"]:
        notes.append(f"投递由 {row['completed_by']} 办结，是唯一办结者")

    leases = []
    for lease in history:
        view = _lease_view(lease, active["id"] if active else None)
        is_latest = latest is not None and lease["id"] == latest["id"]
        view["previous_worker"] = previous["worker"] if previous is not None else None
        view["credential_usable"] = is_latest and credential_owner is not None
        view["credential_status"] = credential_status if is_latest else "历史责任，只可回查"
        view["credential_reason"] = credential_reason if is_latest else "已被新的租约替代"
        view["historical_notes"] = notes if is_latest else []
        if lease["status"] == LEASE_EXPIRED:
            view["notes"] = (
                ["过期责任凭证可用，凭此办理交班"]
                if view["credential_usable"]
                else ["过期责任凭证已失效，只可回查"]
            )
        elif lease["status"] == LEASE_SUPERSEDED:
            view["notes"] = [f"被第 {lease['generation'] + 1} 任租约替代，只可回查"]
        elif lease["status"] == LEASE_COMPLETED:
            view["notes"] = [f"由 {lease['worker']} 办结，是唯一办结者"]
        else:
            view["notes"] = ["当前有效租约，唯一可确认的令牌"]
        leases.append(view)

    job = dict(
        id=row["id"],
        reference=row["reference"],
        message=row["message"],
        state=state,
        worker=worker,
        completed_by=row["completed_by"],
        done=done,
        expires=active["expires_at"] if active is not None else None,
        lease_id=active["id"] if active is not None else None,
        generation=latest["generation"] if latest is not None else 0,
        last_worker=latest["worker"] if latest is not None else None,
        previous_worker=previous["worker"] if previous is not None else None,
        eligible_worker=active["worker"] if active is not None and not done else None,
        handover_eligible=usable,
    )
    return dict(
        job=job,
        credential=credential,
        credential_status=credential_status,
        credential_reason=credential_reason,
        usable=usable,
        previous_worker=previous["worker"] if previous is not None else None,
        expired_responsibility=(
            next(view for view in leases if credential_owner is not None
                 and view["lease_id"] == credential_owner["id"])
            if credential_owner is not None else None
        ),
        eligible_worker=job["eligible_worker"],
        current_worker=job["worker"] if active is not None else None,
        history=leases,
        historical_notes=notes,
        handover_eligible=usable,
    )


def leases_overview() -> list[dict[str, Any]]:
    """Every known lease, grouped by delivery, as read by the lease-record module."""
    with database() as conn:
        now = _now()
        _settle(conn, now)
        jobs = []
        for row in conn.execute("SELECT * FROM deliveries ORDER BY id"):
            snapshot = _snapshot(conn, row, now)
            job = dict(snapshot["job"])
            job["leases"] = snapshot["history"]
            job["previous_worker"] = snapshot["previous_worker"]
            job["eligible_worker"] = snapshot["eligible_worker"]
            job["current_worker"] = snapshot["current_worker"]
            job["credential"] = snapshot["credential"]
            job["credential_status"] = snapshot["credential_status"]
            job["credential_reason"] = snapshot["credential_reason"]
            job["credential_usable"] = snapshot["usable"]
            job["historical_notes"] = snapshot["historical_notes"]
            jobs.append(job)
        return jobs


def _job_public(conn: sqlite3.Connection, row: sqlite3.Row, now: float) -> dict[str, Any]:
    return _snapshot(conn, row, now)["job"]


# ---------------------------------------------------------------------------
# handover helpers (also used by the 节点交接 domain service)
# ---------------------------------------------------------------------------


def _handover_view(row: sqlite3.Row) -> dict[str, Any]:
    return dict(
        handover_id=row["id"],
        job_id=row["delivery_id"],
        reference=row["reference"],
        entry_id=row["entry_id"],
        previous_worker=row["previous_worker"],
        to_worker=row["to_worker"],
        worker=row["to_worker"],
        credential=row["credential"],
        status=row["status"],
        outcome=row["outcome"],
        reason=row["reason"],
        created_at=row["created_at"],
        completed_at=row["completed_at"],
        generation=row["generation"],
        granted=bool(row["granted_token"]),
    )


def _record_handover(
    conn: sqlite3.Connection,
    *,
    delivery_id: int,
    reference: str,
    entry_id: int | None,
    previous_worker: str | None,
    to_worker: str,
    credential: str | None,
    status: str,
    outcome: str,
    reason: str | None,
    now: float,
    granted_token: str | None = None,
    generation: int | None = None,
) -> int:
    cursor = conn.execute(
        "INSERT INTO handovers(delivery_id, reference, entry_id, previous_worker, "
        "to_worker, credential, status, outcome, reason, created_at, completed_at, "
        "granted_token, generation) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (delivery_id, reference, entry_id, previous_worker, to_worker, credential,
         status, outcome, reason, now,
         now if status == HANDOVER_DONE else None, granted_token, generation),
    )
    return int(cursor.lastrowid)


def _do_handover(
    conn: sqlite3.Connection,
    row: sqlite3.Row,
    order: HandoverOrder,
    now: float,
    entry_id: int | None = None,
) -> tuple[dict[str, Any], str | None]:
    """Atomic handover. A live renewal wins over a handover, never both."""
    _settle(conn, now)
    delivery_id = row["id"]
    latest = _latest_lease(conn, delivery_id)
    active = _active_lease(conn, delivery_id, now)

    failure: str | None = None
    if row["done"]:
        failure = f"投递已由 {row['completed_by'] or row['worker']} 办结，不能再交班"
    elif active is not None:
        failure = f"投递已由 {active['worker']} 取得有效续领，交班不能替代"
    elif latest is None or latest["status"] != LEASE_EXPIRED:
        failure = "没有可用的过期责任凭证，无法交班"
    elif latest["credential_used"] or latest["invalidated_at"] is not None:
        failure = "过期责任凭证已使用或已失效，旧责任只可回查"
    elif not latest["credential"]:
        failure = "过期责任尚未生成责任凭证"
    elif order.credential and order.credential != latest["credential"]:
        failure = "过期责任凭证不匹配或已失效"
    elif order.from_worker and order.from_worker != latest["worker"]:
        failure = f"交出节点应为上一任执行节点 {latest['worker']}"
    elif order.to_worker == latest["worker"]:
        failure = "接手节点不能与上一任执行节点相同"

    if failure is not None:
        handover_id = _record_handover(
            conn,
            delivery_id=delivery_id,
            reference=row["reference"],
            entry_id=entry_id,
            previous_worker=latest["worker"] if latest is not None else None,
            to_worker=order.to_worker,
            credential=order.credential,
            status=HANDOVER_FAILED,
            outcome="未交班",
            reason=failure,
            now=now,
        )
        payload = dict(
            ok=False,
            handover_id=handover_id,
            job_id=delivery_id,
            reference=row["reference"],
            status=HANDOVER_FAILED,
            message=failure,
            previous_worker=latest["worker"] if latest is not None else None,
            to_worker=order.to_worker,
            worker=order.to_worker,
            current_worker=active["worker"] if active is not None else None,
            eligible_worker=active["worker"] if active is not None else None,
            credential=latest["credential"] if latest is not None else None,
            job=_job_public(conn, row, now),
        )
        return payload, failure

    previous_worker = latest["worker"]
    credential_consumed = latest["credential"]
    lease = _grant(conn, delivery_id, order.to_worker, now, "交班", "交班")
    conn.execute(
        "UPDATE leases SET credential_used=1, invalidated_at=? WHERE id=?",
        (now, latest["id"]),
    )
    handover_id = _record_handover(
        conn,
        delivery_id=delivery_id,
        reference=row["reference"],
        entry_id=entry_id,
        previous_worker=previous_worker,
        to_worker=order.to_worker,
        credential=credential_consumed,
        status=HANDOVER_DONE,
        outcome="已交班",
        reason=None,
        now=now,
        granted_token=lease["token"],
        generation=lease["generation"],
    )
    fresh = conn.execute("SELECT * FROM deliveries WHERE id=?", (delivery_id,)).fetchone()
    payload = dict(
        ok=True,
        handover_id=handover_id,
        job_id=delivery_id,
        reference=row["reference"],
        status=HANDOVER_DONE,
        message=f"投递已交班给 {order.to_worker}",
        previous_worker=previous_worker,
        to_worker=order.to_worker,
        worker=order.to_worker,
        eligible_worker=order.to_worker,
        current_worker=order.to_worker,
        token=lease["token"],
        lease_id=lease["lease_id"],
        generation=lease["generation"],
        expires=lease["expires"],
        credential=credential_consumed,
        credential_consumed=credential_consumed,
        job=_job_public(conn, fresh, now),
    )
    return payload, None


def _delivery_by_reference(conn: sqlite3.Connection, reference: str) -> sqlite3.Row | None:
    return conn.execute(
        "SELECT * FROM deliveries WHERE reference=?", (reference,)
    ).fetchone()


def resolve_reference(values: Iterable[Any]) -> str | None:
    """Find the delivery reference mentioned by a handover/lease record."""
    texts = [str(value).strip() for value in values if str(value or "").strip()]
    if not texts:
        return None
    with database() as conn:
        references = [row["reference"] for row in conn.execute("SELECT reference FROM deliveries")]
    for text in texts:
        if text in references:
            return text
    for text in texts:
        matches = [reference for reference in references if reference and reference in text]
        if matches:
            return max(matches, key=len)
    return None


def snapshot_by_reference(reference: str) -> dict[str, Any] | None:
    try:
        with database() as conn:
            now = _now()
            _settle(conn, now)
            row = _delivery_by_reference(conn, reference)
            if row is None:
                return None
            snapshot = _snapshot(conn, row, now)
            return dict(
                **snapshot,
                credential_alias=snapshot["credential"],
                expired_credential=snapshot["credential"],
            )
    except HTTPException:
        return None


def credential_by_reference(reference: str) -> dict[str, Any] | None:
    snapshot = snapshot_by_reference(reference)
    if snapshot is None:
        return None
    return _credential_payload(snapshot)


def _credential_payload(snapshot: dict[str, Any]) -> dict[str, Any]:
    """The expired-responsibility credential as read by the handover desk."""
    job = snapshot["job"]
    previous = snapshot["previous_worker"]
    return dict(
        job_id=job["id"],
        reference=job["reference"],
        status=snapshot["credential_status"],
        usable=snapshot["usable"],
        reason=snapshot["credential_reason"],
        credential=snapshot["credential"],
        expired_credential=snapshot["credential"],
        previous_worker=previous,
        current_worker=snapshot["current_worker"],
        eligible_worker=snapshot["eligible_worker"],
        expired_responsibility=snapshot["expired_responsibility"],
        previous_notes=snapshot["historical_notes"],
        history=snapshot["history"],
        job=job,
        dispatch=snapshot,
    )


def handover_for_reference(
    reference: str,
    *,
    to_worker: str,
    from_worker: str | None = None,
    credential: str | None = None,
    entry_id: int | None = None,
) -> tuple[dict[str, Any] | None, str | None]:
    """Handover entry point used by the 节点交接 domain service."""
    if not str(to_worker or "").strip():
        return None, "缺少接手节点，无法交班"
    with database() as conn:
        now = _now()
        row = _delivery_by_reference(conn, reference)
        if row is None:
            return None, f"投递 {reference} 不存在"
        order = HandoverOrder(
            to_worker=str(to_worker).strip(),
            from_worker=str(from_worker).strip() if from_worker else None,
            credential=str(credential).strip() if credential else None,
        )
        payload, error = _do_handover(conn, row, order, now, entry_id=entry_id)
        return payload, error


# ---------------------------------------------------------------------------
# routes
# ---------------------------------------------------------------------------


@router.post("/jobs")
def enqueue(item: Delivery):
    with database() as conn:
        now = _now()
        conn.execute(
            "INSERT INTO deliveries(reference,message) VALUES (?,?) ON CONFLICT(reference) DO NOTHING",
            (item.reference, item.message),
        )
        row = conn.execute(
            "SELECT * FROM deliveries WHERE reference=?", (item.reference,)
        ).fetchone()
        if row["message"] != item.message:
            mismatch = True
        else:
            mismatch = False
            result = _job_public(conn, row, now)
    if mismatch:
        raise HTTPException(409, "该业务编号已用于另一条消息")
    return result


@router.get("/jobs")
def jobs():
    with database() as conn:
        now = _now()
        _settle(conn, now)
        return [
            _job_public(conn, row, now)
            for row in conn.execute("SELECT * FROM deliveries ORDER BY id DESC LIMIT 100")
        ]


@router.get("/jobs/{job_id}")
def job_detail(job_id: int):
    with database() as conn:
        now = _now()
        _settle(conn, now)
        row = conn.execute("SELECT * FROM deliveries WHERE id=?", (job_id,)).fetchone()
        if row is None:
            raise HTTPException(404, "投递不存在")
        snapshot = _snapshot(conn, row, now)
        snapshot["id"] = job_id
        snapshot["reference"] = row["reference"]
        return snapshot


@router.get("/jobs/{job_id}/leases")
def job_leases(job_id: int):
    with database() as conn:
        now = _now()
        _settle(conn, now)
        row = conn.execute("SELECT * FROM deliveries WHERE id=?", (job_id,)).fetchone()
        if row is None:
            raise HTTPException(404, "投递不存在")
        snapshot = _snapshot(conn, row, now)
        return dict(
            job=snapshot["job"],
            history=snapshot["history"],
            previous_worker=snapshot["previous_worker"],
            eligible_worker=snapshot["eligible_worker"],
        )


def _credential_response(job_id: int) -> dict[str, Any]:
    with database() as conn:
        now = _now()
        _settle(conn, now)
        row = conn.execute("SELECT * FROM deliveries WHERE id=?", (job_id,)).fetchone()
        if row is None:
            raise HTTPException(404, "投递不存在")
        return _credential_payload(_snapshot(conn, row, now))


@router.get("/jobs/{job_id}/responsibility")
def job_responsibility(job_id: int):
    return _credential_response(job_id)


@router.get("/jobs/{job_id}/credential")
def job_credential(job_id: int):
    return _credential_response(job_id)


@router.get("/jobs/{job_id}/expired-responsibility")
def job_expired_responsibility(job_id: int):
    return _credential_response(job_id)


@router.post("/claim")
def claim(item: Lease):
    with database() as conn:
        now = _now()
        _settle(conn, now)
        query = (
            "SELECT * FROM deliveries WHERE done=0 "
            "AND (expires IS NULL OR expires<=?)"
        )
        params: list[Any] = [now]
        if item.job_id is not None:
            query += " AND id=?"
            params.append(item.job_id)
        elif item.reference is not None:
            query += " AND reference=?"
            params.append(item.reference)
        row = conn.execute(query + " ORDER BY id LIMIT 1", params).fetchone()
        if row is None:
            if item.job_id is not None or item.reference is not None:
                raise HTTPException(409, "该投递当前没有可领取的租约")
            raise HTTPException(409, "暂时没有可领取的投递")
        lease = _grant(conn, row["id"], item.worker, now, "领取", "领取")
    return dict(
        id=row["id"],
        reference=row["reference"],
        worker=item.worker,
        token=lease["token"],
        expires=lease["expires"],
        lease_id=lease["lease_id"],
        generation=lease["generation"],
        state="执行中",
    )


def _renew(job_id: int, item: Lease):
    with database() as conn:
        now = _now()
        _settle(conn, now)
        row = conn.execute("SELECT * FROM deliveries WHERE id=?", (job_id,)).fetchone()
        if row is None:
            raise HTTPException(404, "投递不存在")
        if row["done"]:
            raise HTTPException(409, f"投递已由 {row['completed_by'] or row['worker']} 办结")
        active = _active_lease(conn, job_id, now)
        if item.token:
            # Extending one's own still-valid lease; an expired or foreign
            # token can never be used to reclaim a delivery.
            if (
                active is not None
                and active["token"] == item.token
                and active["worker"] == item.worker
            ):
                lease = _extend(conn, active, now)
                return dict(id=job_id, reference=row["reference"], **lease,
                            expires=lease["expires"], state="执行中")
            raise HTTPException(409, "该令牌对应的租约已失效，续领未获准")
        if active is not None:
            raise HTTPException(
                409,
                f"投递已由 {active['worker']} 取得有效续领，续领未获准",
            )
        lease = _grant(conn, job_id, item.worker, now, "续领", "续领")
        return dict(
            id=job_id,
            reference=row["reference"],
            worker=item.worker,
            token=lease["token"],
            expires=lease["expires"],
            lease_id=lease["lease_id"],
            generation=lease["generation"],
            renewed=True,
            state="执行中",
        )


@router.post("/jobs/{job_id}/renew")
def renew(job_id: int, item: Lease):
    return _renew(job_id, item)


@router.post("/jobs/{job_id}/renewal")
def renewal(job_id: int, item: Lease):
    return _renew(job_id, item)


@router.post("/jobs/{job_id}/reclaim")
def reclaim(job_id: int, item: Lease):
    return _renew(job_id, item)


def _handover_route(job_id: int, order: HandoverOrder, entry_id: int | None = None):
    with database() as conn:
        now = _now()
        row = conn.execute("SELECT * FROM deliveries WHERE id=?", (job_id,)).fetchone()
        if row is None:
            raise HTTPException(404, "投递不存在")
        payload, error = _do_handover(conn, row, order, now, entry_id=entry_id)
    if error is not None:
        raise HTTPException(409, detail=error, headers={"X-Handover-Id": str(payload["handover_id"])})
    return payload


@router.post("/jobs/{job_id}/handover")
def handover(job_id: int, order: HandoverOrder):
    return _handover_route(job_id, order)


@desk_router.post("/handover")
def handover_desk(order: HandoverOrder):
    """Handover desk entry point: the order names the delivery itself."""
    if order.job_id is not None:
        return _handover_route(order.job_id, order)
    reference = order.reference
    if not reference:
        raise HTTPException(422, "交班请求缺少投递编号或投递 id")
    with database() as conn:
        row = _delivery_by_reference(conn, reference)
        if row is None:
            raise HTTPException(404, f"投递 {reference} 不存在")
        job_id = row["id"]
    return _handover_route(job_id, order)


@desk_router.get("/handovers")
def handovers(reference: str | None = None, job_id: int | None = None):
    clauses: list[str] = []
    params: list[Any] = []
    if reference:
        clauses.append("reference=?")
        params.append(reference)
    if job_id is not None:
        clauses.append("delivery_id=?")
        params.append(job_id)
    query = "SELECT * FROM handovers"
    if clauses:
        query += " WHERE " + " AND ".join(clauses)
    query += " ORDER BY id DESC LIMIT 200"
    with database() as conn:
        return [_handover_view(row) for row in conn.execute(query, params)]


def _handover_detail(conn: sqlite3.Connection, row: sqlite3.Row, now: float) -> dict[str, Any]:
    view = _handover_view(row)
    delivery = conn.execute(
        "SELECT * FROM deliveries WHERE id=?", (row["delivery_id"],)
    ).fetchone()
    if delivery is not None:
        snapshot = _snapshot(conn, delivery, now)
        view["dispatch"] = snapshot
        view["current_worker"] = snapshot["current_worker"]
        view["eligible_worker"] = snapshot["eligible_worker"]
        view["previous_worker"] = snapshot["previous_worker"]
        view["credential"] = snapshot["credential"]
        view["credential_usable"] = snapshot["usable"]
        view["credential_status"] = snapshot["credential_status"]
        view["credential_reason"] = snapshot["credential_reason"]
        view["historical_notes"] = snapshot["historical_notes"]
        view["history"] = snapshot["history"]
    return view


@desk_router.get("/handovers/{handover_id}")
def handover_detail(handover_id: int):
    with database() as conn:
        row = conn.execute("SELECT * FROM handovers WHERE id=?", (handover_id,)).fetchone()
        if row is None:
            raise HTTPException(404, "交班记录不存在")
        now = _now()
        _settle(conn, now)
        return _handover_detail(conn, row, now)


def handover_view_by_id(handover_id: int) -> dict[str, Any] | None:
    """Shared reader for the 节点交接 module (returns None when not found)."""
    with database() as conn:
        row = conn.execute("SELECT * FROM handovers WHERE id=?", (handover_id,)).fetchone()
        if row is None:
            return None
        now = _now()
        _settle(conn, now)
        return _handover_detail(conn, row, now)


@router.post("/jobs/{job_id}/ack")
def acknowledge(job_id: int, receipt: Receipt):
    with database() as conn:
        now = _now()
        _settle(conn, now)
        row = conn.execute("SELECT * FROM deliveries WHERE id=?", (job_id,)).fetchone()
        if row is None:
            raise HTTPException(404, "投递不存在")
        if row["done"]:
            # The delivery already has its single completer; no token may confirm
            # it again, not even the one that completed it.
            raise HTTPException(
                409,
                f"该投递已由 {row['completed_by'] or row['worker']} 办结，"
                "迟到的令牌不能再次确认",
            )
        if not row["token"] or row["token"] != receipt.token:
            raise HTTPException(409, "租约已失效，重新领取后确认")
        if row["expires"] is None or row["expires"] <= now:
            raise HTTPException(409, "租约已失效，重新领取后确认")
        worker = row["worker"]
        conn.execute(
            "UPDATE deliveries SET done=1, completed_by=?, completed_token=? WHERE id=?",
            (worker, receipt.token, job_id),
        )
        conn.execute(
            "UPDATE leases SET status=?, ended_at=?, end_reason=? WHERE token=? AND status=?",
            (LEASE_COMPLETED, now, "已办结", receipt.token, LEASE_ACTIVE),
        )
        return dict(
            id=job_id,
            state="已完成",
            worker=worker,
            completed_by=worker,
            idempotent=False,
        )
