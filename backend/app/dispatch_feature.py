"""Durable handoff queue.

v2.0 receivers acknowledge a delivery by job id + lease token.  A v2.1 receiver
additionally numbers every acquisition as an explicit *claim round* and signs
its receipts.  Both protocols share one SQLite database, so a legacy
acknowledgement and a v2.1 acknowledgement can never close the same work twice.

Migration rules (``_migrate``):

* a legal v2.0 delivery keeps its original task number (``deliveries.id`` /
  ``deliveries.reference``) and its original token;
* a completion committed by v2.0 before the cut-over is adopted as a completed
  round, so a lost response is replayed instead of rejected;
* a lease that was still open is adopted as an open v2.0 round;
* the persisted handling facts -- round number, owning protocol, site, token
  and receipt key -- decide which round a submission belongs to, never the
  receipt text.  Equal text in the next round is therefore a distinct fact,
  while the same text seen through both v2.0 and v2.1 entry points during a
  rollback is folded into one fact of one round.
"""

from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import time
from uuid import uuid4

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

router = APIRouter(prefix="/api/dispatch", tags=["投递"])

LEASE_SECONDS = 60

V20 = "v2.0"
V21 = "v2.1"


class Delivery(BaseModel):
    reference: str = Field(min_length=1, max_length=100, pattern=r"\S")
    message: str = Field(min_length=1, max_length=2000, pattern=r"\S")


class Lease(BaseModel):
    worker: str = Field(min_length=1, max_length=100, pattern=r"\S")


class Receipt(BaseModel):
    """v2.0 receipt plus optional v2.1 signature fields.

    Only ``token`` is required, so every legal legacy payload keeps working.
    """

    token: str = Field(min_length=1, max_length=100)
    result: str = Field(default="完成", max_length=200)
    summary: str = Field(default="", max_length=2000)
    signature: str | None = Field(default=None, max_length=200)


class RoundReceipt(Receipt):
    round_id: int = Field(ge=1)


class Supply(BaseModel):
    token: str = Field(min_length=1, max_length=100)
    content: str = Field(min_length=1, max_length=2000, pattern=r"\S")
    signature: str | None = Field(default=None, max_length=200)


class RoundSupply(Supply):
    round_id: int = Field(ge=1)


class Reopen(BaseModel):
    operator: str = Field(min_length=1, max_length=100, pattern=r"\S")
    note: str = Field(default="", max_length=2000)
    open_round: bool = Field(
        default=True,
        description="重开后允许下一领取轮次；新一轮从空开始，旧轮材料不复制",
    )


@contextmanager
def database():
    path = Path(os.environ.get("DISPATCH_DB", "runtime/dispatch.sqlite3"))
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        with conn:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS deliveries (id INTEGER PRIMARY KEY, reference TEXT UNIQUE NOT NULL, message TEXT NOT NULL, worker TEXT, token TEXT, expires REAL, done INTEGER NOT NULL DEFAULT 0)"
            )
            conn.execute(
                "CREATE TABLE IF NOT EXISTS claim_rounds ("
                "id INTEGER PRIMARY KEY, job_id INTEGER NOT NULL, task_ref TEXT NOT NULL,"
                "round_no INTEGER NOT NULL, site TEXT NOT NULL, token TEXT NOT NULL,"
                "ingress TEXT NOT NULL, status TEXT NOT NULL, opened_at REAL NOT NULL,"
                "lease_until REAL NOT NULL, closed_at REAL, result TEXT, summary TEXT,"
                "UNIQUE(job_id, round_no))"
            )
            conn.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS one_open_round_per_job "
                "ON claim_rounds(job_id) WHERE status='open'"
            )
            conn.execute(
                "CREATE TABLE IF NOT EXISTS round_receipts ("
                "id INTEGER PRIMARY KEY, round_id INTEGER NOT NULL, job_id INTEGER NOT NULL,"
                "kind TEXT NOT NULL, ingress TEXT NOT NULL, content_key TEXT NOT NULL,"
                "payload TEXT NOT NULL, received_at REAL NOT NULL,"
                "effective INTEGER NOT NULL DEFAULT 1, confirmed INTEGER NOT NULL DEFAULT 0,"
                "UNIQUE(round_id, kind, content_key))"
            )
            conn.execute(
                "CREATE TABLE IF NOT EXISTS receipt_ingests ("
                "receipt_id INTEGER NOT NULL, ingress TEXT NOT NULL, received_at REAL NOT NULL,"
                "PRIMARY KEY(receipt_id, ingress))"
            )
            conn.execute(
                "CREATE TABLE IF NOT EXISTS round_events ("
                "id INTEGER PRIMARY KEY, job_id INTEGER NOT NULL, kind TEXT NOT NULL,"
                "actor TEXT NOT NULL, detail TEXT, at REAL NOT NULL)"
            )
            conn.execute("BEGIN IMMEDIATE")
            _migrate(conn)
            yield conn
    finally:
        conn.close()


# ---------------------------------------------------------------- helpers


def _key(content: str) -> str:
    """Receipt identity inside one round: the received content, never the text alone."""
    return hashlib.sha256(content.strip().encode("utf-8")).hexdigest()


def _completion_key(result: str, summary: str) -> str:
    return _key(f"{result}\n{summary}")


def public(row):
    state = (
        "已完成"
        if row["done"]
        else "执行中"
        if (row["expires"] or 0) > time.time()
        else "待领取"
    )
    return dict(
        id=row["id"],
        reference=row["reference"],
        message=row["message"],
        state=state,
        worker=row["worker"],
    )


def _get_job(conn, job_id: int):
    row = conn.execute("SELECT * FROM deliveries WHERE id=?", (job_id,)).fetchone()
    if row is None:
        raise HTTPException(404, "投递不存在")
    return row


def _find_job(conn, task_id: str):
    """Reopen accepts the original task number: numeric job id or reference."""
    if task_id.isdigit():
        row = conn.execute(
            "SELECT * FROM deliveries WHERE id=?", (int(task_id,))
        ).fetchone()
    else:
        row = None
    if row is None:
        row = conn.execute(
            "SELECT * FROM deliveries WHERE reference=?", (task_id,)
        ).fetchone()
    if row is None:
        raise HTTPException(404, f"任务 {task_id} 不存在")
    return row


def _rounds(conn, job_id: int) -> list[sqlite3.Row]:
    return conn.execute(
        "SELECT * FROM claim_rounds WHERE job_id=? ORDER BY round_no", (job_id,)
    ).fetchall()


def _open_round_of(conn, job_id: int):
    return conn.execute(
        "SELECT * FROM claim_rounds WHERE job_id=? AND status='open' "
        "ORDER BY round_no DESC LIMIT 1",
        (job_id,),
    ).fetchone()


def _round_by_token(conn, job_id: int, token: str):
    return conn.execute(
        "SELECT * FROM claim_rounds WHERE job_id=? AND token=? "
        "ORDER BY round_no DESC LIMIT 1",
        (job_id, token),
    ).fetchone()


def _next_round_no(conn, job_id: int) -> int:
    row = conn.execute(
        "SELECT MAX(round_no) AS n FROM claim_rounds WHERE job_id=?", (job_id,)
    ).fetchone()
    return int(row["n"] or 0) + 1


def _set_delivery(conn, job_id: int, *, worker: str, token: str, expires: float,
                  done: int) -> None:
    conn.execute(
        "UPDATE deliveries SET worker=?,token=?,expires=?,done=? WHERE id=?",
        (worker, token, expires, done, job_id),
    )


def _new_round(conn, job, site: str, ingress: str) -> sqlite3.Row:
    """Open the next explicit claim round for a job."""
    now = time.time()
    previous = _open_round_of(conn, job["id"])
    if previous is not None:
        if previous["lease_until"] > now and (
            previous["ingress"] != ingress or previous["site"] != site
        ):
            # Cut-over guard: while a round is live, only the protocol and
            # site that acquired it may act; everyone else may only read the
            # case, and other sites get their own numbered round later.
            raise HTTPException(
                409,
                f"本轮正由 {previous['site']}({previous['ingress']}) 领取，"
                f"{site}({ingress}) 只能回查",
            )
        if previous["lease_until"] > now:
            return previous  # idempotent re-claim by the owning party
        conn.execute(
            "UPDATE claim_rounds SET status='expired',closed_at=? WHERE id=?",
            (now, previous["id"]),
        )
    token = uuid4().hex
    lease_until = now + LEASE_SECONDS
    conn.execute(
        "INSERT INTO claim_rounds(job_id, task_ref, round_no, site, token, ingress,"
        "status, opened_at, lease_until) VALUES (?,?,?,?,?,?,?,?,?)",
        (job["id"], job["reference"], _next_round_no(conn, job["id"]), site,
         token, ingress, "open", now, lease_until),
    )
    _set_delivery(
        conn, job["id"], worker=site, token=token, expires=lease_until, done=0
    )
    return conn.execute(
        "SELECT * FROM claim_rounds WHERE job_id=? AND token=?",
        (job["id"], token),
    ).fetchone()


def _round_out(rnd) -> dict:
    return dict(
        job_id=rnd["job_id"],
        task_id=rnd["job_id"],
        reference=rnd["task_ref"],
        round_id=rnd["id"],
        round_no=rnd["round_no"],
        site=rnd["site"],
        token=rnd["token"],
        expires=rnd["lease_until"],
        protocol=rnd["ingress"],
    )


# ---------------------------------------------------------------- migration


def _adopt_legacy_round(conn, job, status: str, now: float) -> sqlite3.Row:
    """Round 1 for a delivery handled entirely by v2.0.

    A completed legacy delivery also gets its completion receipt row, so the
    lost v2.0 response replays the same fact instead of inventing a new one.
    """
    conn.execute(
        "INSERT INTO claim_rounds(job_id, task_ref, round_no, site, token, ingress,"
        "status, opened_at, lease_until, closed_at, result, summary) "
        "VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
        (job["id"], job["reference"], 1, job["worker"] or "", job["token"] or "",
         V20, status, now, job["expires"] or now,
         now if status == "completed" else None,
         "完成" if status == "completed" else None,
         "" if status == "completed" else None),
    )
    rnd = conn.execute(
        "SELECT * FROM claim_rounds WHERE job_id=? AND round_no=1", (job["id"],)
    ).fetchone()
    if status == "completed":
        _store_receipt(
            conn, rnd, "completion", V20, _completion_key("完成", ""),
            {"result": "完成", "summary": "", "signature": None},
            now, confirmed=1,
        )
    return rnd


def _store_receipt(conn, rnd, kind: str, ingress: str, content_key: str,
                   payload: dict, now: float, confirmed: int) -> tuple[sqlite3.Row, bool]:
    encoded = json.dumps(payload, ensure_ascii=False)
    cursor = conn.execute(
        "INSERT INTO round_receipts(round_id, job_id, kind, ingress, content_key,"
        "payload, received_at, effective, confirmed) VALUES (?,?,?,?,?,?,?,1,?) "
        "ON CONFLICT(round_id, kind, content_key) DO NOTHING",
        (rnd["id"], rnd["job_id"], kind, ingress, content_key, encoded, now,
         confirmed),
    )
    row = conn.execute(
        "SELECT * FROM round_receipts WHERE round_id=? AND kind=? AND content_key=?",
        (rnd["id"], kind, content_key),
    ).fetchone()
    return row, cursor.rowcount == 0


def _sighting(conn, receipt_id: int, ingress: str, now: float) -> bool:
    cursor = conn.execute(
        "INSERT OR IGNORE INTO receipt_ingests(receipt_id, ingress, received_at) "
        "VALUES (?,?,?)",
        (receipt_id, ingress, now),
    )
    return cursor.rowcount == 0


def _migrate(conn) -> None:
    """Adopt v2.0 deliveries into rounds and reconcile rollback artefacts.

    Runs inside every write transaction, acts only while the persisted v2.0
    delivery state and the round state disagree, and never writes a second
    completion.
    """
    now = time.time()
    for job in conn.execute("SELECT * FROM deliveries").fetchall():
        rounds = _rounds(conn, job["id"])
        if not rounds:
            if job["done"]:
                _adopt_legacy_round(conn, job, "completed", now)
            elif job["worker"] and job["token"]:
                _adopt_legacy_round(conn, job, "open", now)
            continue

        latest = rounds[-1]
        token_in_rounds = any(r["token"] == (job["token"] or "") for r in rounds)

        if job["done"] and latest["status"] == "open":
            # A rolled-back v2.0 binary closed the delivery without knowing
            # about rounds.  Fold that persisted fact into the round exactly
            # once; the completion stays closed and confirmed.
            _store_receipt(
                conn, latest, "completion", V20,
                _completion_key("完成", ""),
                {"result": "完成", "summary": "", "signature": None},
                now, confirmed=1,
            )
            conn.execute(
                "UPDATE claim_rounds SET status='completed',closed_at=?,"
                "result='完成',summary='' WHERE id=?",
                (now, latest["id"]),
            )
            conn.execute(
                "UPDATE round_receipts SET confirmed=1 WHERE round_id=?",
                (latest["id"],),
            )
            conn.execute("UPDATE deliveries SET done=1 WHERE id=?", (job["id"],))
        elif not job["done"] and latest["status"] == "completed":
            # A v2.1 closure must also look closed to a rolled-back v2.0
            # binary, which only inspects deliveries.done.  An explicit,
            # later station-master reopen is the one lawful exception.
            reopen_event = conn.execute(
                "SELECT MAX(at) AS at FROM round_events "
                "WHERE job_id=? AND kind='reopen'",
                (job["id"],),
            ).fetchone()
            if not reopen_event["at"] or reopen_event["at"] <= (
                latest["closed_at"] or 0
            ):
                conn.execute(
                    "UPDATE deliveries SET done=1 WHERE id=?", (job["id"],)
                )
        elif (
            not job["done"]
            and job["worker"]
            and job["token"]
            and not token_in_rounds
            and latest["status"] != "open"
        ):
            # A rolled-back v2.0 binary re-claimed an expired lease without
            # recording a round.  Adopt that lease as the next round so the
            # unconfirmed submission remains addressable.
            conn.execute(
                "INSERT INTO claim_rounds(job_id, task_ref, round_no, site, token,"
                "ingress, status, opened_at, lease_until) VALUES (?,?,?,?,?,?,?,?,?)",
                (job["id"], job["reference"], _next_round_no(conn, job["id"]),
                 job["worker"], job["token"], V20, "open", now,
                 job["expires"] or now),
            )


# ---------------------------------------------------------------- v2.0 ingress


@router.post("/jobs")
def enqueue(item: Delivery):
    with database() as conn:
        conn.execute(
            "INSERT INTO deliveries(reference,message) VALUES (?,?) ON CONFLICT(reference) DO NOTHING",
            (item.reference, item.message),
        )
        row = conn.execute(
            "SELECT * FROM deliveries WHERE reference=?", (item.reference,)
        ).fetchone()
        if row["message"] != item.message:
            raise HTTPException(409, "该业务编号已用于另一条消息")
        return public(row)


@router.get("/jobs")
def jobs():
    with database() as conn:
        return [
            public(row)
            for row in conn.execute(
                "SELECT * FROM deliveries ORDER BY id DESC LIMIT 100"
            )
        ]


@router.post("/claim")
def claim(item: Lease):
    """v2.0 queue claim; opens the corresponding explicit v2.0 round."""
    with database() as conn:
        now = time.time()
        row = conn.execute(
            "SELECT * FROM deliveries WHERE done=0 AND COALESCE(expires,0)<=? "
            "AND NOT EXISTS ("
            " SELECT 1 FROM claim_rounds r WHERE r.job_id=deliveries.id"
            " AND r.status='open' AND r.lease_until>?) "
            "ORDER BY id LIMIT 1",
            (now, now),
        ).fetchone()
        if row is None:
            raise HTTPException(409, "暂时没有可领取的投递")
        rnd = _new_round(conn, row, item.worker, V20)
        return dict(id=row["id"], token=rnd["token"], expires=rnd["lease_until"],
                    round_id=rnd["id"], round_no=rnd["round_no"], protocol=V20)


@router.post("/jobs/{job_id}/ack")
def acknowledge(job_id: int, receipt: Receipt):
    """v2.0 acknowledgement; also replays a persisted closure."""
    with database() as conn:
        job = _get_job(conn, job_id)
        rnd = _round_by_token(conn, job_id, receipt.token)
        if rnd is None and not job["done"] and receipt.token == (job["token"] or ""):
            rnd = _new_round(conn, job, job["worker"] or "", V20)
        if rnd is None:
            raise HTTPException(409, "租约已失效，重新领取后确认")
        return _close(conn, job, rnd, V20, receipt.result, receipt.summary,
                      receipt.signature)


@router.post("/jobs/{job_id}/supplement")
def supplement(job_id: int, supply: Supply):
    """v2.0 entry for supporting material."""
    with database() as conn:
        job = _get_job(conn, job_id)
        rnd = _round_by_token(conn, job_id, supply.token)
        if rnd is None:
            raise HTTPException(409, "租约已失效，无法补充材料")
        return _attach_supplement(conn, job, rnd, V20, supply.content,
                                  supply.signature)


@router.get("/jobs/{job_id}/case")
def legacy_case(job_id: int):
    """Read-only case file available to both protocols."""
    with database() as conn:
        return _case_file(conn, _get_job(conn, job_id))


# ---------------------------------------------------------------- v2.1 ingress


@router.post("/v2.1/claim")
def claim_next(item: Lease):
    """v2.1 queue claim.  A live round of either protocol is left untouched."""
    with database() as conn:
        now = time.time()
        job = conn.execute(
            "SELECT * FROM deliveries WHERE done=0 AND COALESCE(expires,0)<=? "
            "AND NOT EXISTS ("
            " SELECT 1 FROM claim_rounds r WHERE r.job_id=deliveries.id"
            " AND r.status='open' AND r.lease_until>?) "
            "ORDER BY id LIMIT 1",
            (now, now),
        ).fetchone()
        if job is None:
            raise HTTPException(409, "暂时没有可领取的投递")
        return _round_out(_new_round(conn, job, item.worker, V21))


@router.post("/v2.1/jobs/{job_id}/claim")
def claim_round(job_id: int, item: Lease):
    """Explicit v2.1 claim.

    Also reopens a closed legacy case: the new round starts empty and never
    inherits the old round's receipts.
    """
    with database() as conn:
        job = _get_job(conn, job_id)
        return _round_out(_new_round(conn, job, item.worker, V21))


@router.post("/v2.1/jobs/{job_id}/ack")
def acknowledge_round(job_id: int, receipt: RoundReceipt):
    with database() as conn:
        job = _get_job(conn, job_id)
        rnd = _round(conn, job_id, receipt.round_id)
        if rnd["token"] != receipt.token:
            raise HTTPException(409, "轮次令牌失效，重新领取后确认")
        return _close(conn, job, rnd, V21, receipt.result, receipt.summary,
                      receipt.signature)


@router.post("/v2.1/jobs/{job_id}/supplement")
def supplement_round(job_id: int, supply: RoundSupply):
    with database() as conn:
        job = _get_job(conn, job_id)
        rnd = _round(conn, job_id, supply.round_id)
        if rnd["token"] != supply.token:
            raise HTTPException(409, "轮次令牌失效，无法补充材料")
        return _attach_supplement(conn, job, rnd, V21, supply.content,
                                  supply.signature)


@router.get("/v2.1/jobs/{job_id}/case")
def round_case(job_id: int):
    with database() as conn:
        return _case_file(conn, _get_job(conn, job_id))


@router.post("/v2.1/tasks/{task_id}/reopen")
def reopen(task_id: str, body: Reopen):
    """Station master reopens by the original task number.

    The response keeps the actually effective closure and its supporting
    material as they were, and optionally returns the case to the claimable
    list.  Whoever claims next opens a fresh, empty round: old-round material
    is never carried over and the old closure is never erased.
    """
    with database() as conn:
        job = _find_job(conn, task_id)
        now = time.time()
        if body.open_round:
            live = _open_round_of(conn, job["id"])
            if live is not None and live["lease_until"] > now:
                raise HTTPException(
                    409,
                    f"仍有 {live['site']}({live['ingress']}) 领取中的轮次，"
                    "不能重开下一轮",
                )
            if live is not None:
                conn.execute(
                    "UPDATE claim_rounds SET status='expired',closed_at=? WHERE id=?",
                    (now, live["id"]),
                )
        # Only an explicit station-master reopen returns a confirmed case to
        # the claimable list; migration and recovery never do.
        _set_delivery(
            conn, job["id"], worker="", token="", expires=0,
            done=0 if body.open_round else job["done"],
        )
        conn.execute(
            "INSERT INTO round_events(job_id,kind,actor,detail,at) VALUES (?,?,?,?,?)",
            (job["id"], "reopen", body.operator, body.note, now),
        )
        job = conn.execute(
            "SELECT * FROM deliveries WHERE id=?", (job["id"],)
        ).fetchone()
        result = _case_file(conn, job)
        result["reopened_at"] = now
        result["reopened_by"] = body.operator
        result["claimable"] = bool(body.open_round)
        return result


@router.get("/v2.1/tasks/{task_id}/case")
def reopen_case(task_id: str):
    with database() as conn:
        return _case_file(conn, _find_job(conn, task_id))


# ---------------------------------------------------------------- shared logic


def _round(conn, job_id: int, round_id: int) -> sqlite3.Row:
    rnd = conn.execute(
        "SELECT * FROM claim_rounds WHERE id=? AND job_id=?", (round_id, job_id)
    ).fetchone()
    if rnd is None:
        raise HTTPException(404, "领取轮次不存在")
    return rnd


def _receipts(conn, round_id: int) -> list[sqlite3.Row]:
    return conn.execute(
        "SELECT * FROM round_receipts WHERE round_id=? ORDER BY id", (round_id,)
    ).fetchall()


def _close(conn, job, rnd, ingress: str, result: str, summary: str,
           signature: str | None) -> dict:
    if rnd["status"] == "completed":
        # Already closed: return the persisted closure.  No second completion
        # row, no moved closed_at, no duplicate case.
        completion = next(
            (r for r in _receipts(conn, rnd["id"]) if r["kind"] == "completion"),
            None,
        )
        return _closure(job, rnd, completion, replayed=True, authority="query")
    if rnd["status"] != "open":
        raise HTTPException(409, "该领取轮次已失效，重新领取后确认")

    now = time.time()
    if rnd["lease_until"] > now and rnd["ingress"] != ingress:
        # Before confirmation the round belongs to the protocol that acquired
        # it.  The other protocol may read the case but must not submit it.
        raise HTTPException(
            409,
            f"本轮由 {rnd['ingress']} 领取，{ingress} 只能回查",
        )
    # A lapsed lease is recovered by whichever protocol re-presents the same
    # round token: service restarts and deployment rollbacks reconnect the
    # unconfirmed submission instead of stranding it.

    if not any(r["kind"] == "completion" for r in _receipts(conn, rnd["id"])):
        completion, _ = _store_receipt(
            conn, rnd, "completion", ingress,
            _completion_key(result, summary),
            {"result": result, "summary": summary, "signature": signature},
            now, confirmed=1,
        )
    else:
        completion = next(
            r for r in _receipts(conn, rnd["id"]) if r["kind"] == "completion"
        )
    _sighting(conn, completion["id"], ingress, now)
    conn.execute(
        "UPDATE round_receipts SET confirmed=1 WHERE round_id=?", (rnd["id"],)
    )
    conn.execute(
        "UPDATE claim_rounds SET status='completed',closed_at=?,result=?,summary=? "
        "WHERE id=?",
        (now, result, summary, rnd["id"]),
    )
    # A rolled-back v2.0 binary only understands deliveries.done.
    conn.execute("UPDATE deliveries SET done=1 WHERE id=?", (job["id"],))
    rnd = conn.execute(
        "SELECT * FROM claim_rounds WHERE id=?", (rnd["id"],)
    ).fetchone()
    return _closure(job, rnd, completion, replayed=False, authority="submit")


def _closure(job, rnd, completion, *, replayed: bool, authority: str) -> dict:
    payload = json.loads(completion["payload"]) if completion else {}
    return dict(
        job_id=job["id"],
        task_id=job["id"],
        reference=job["reference"],
        round_id=rnd["id"],
        round_no=rnd["round_no"],
        status="completed",
        state="已完成",
        result=rnd["result"] if rnd["result"] is not None else payload.get("result"),
        summary=rnd["summary"] if rnd["summary"] is not None else payload.get("summary"),
        signature=payload.get("signature"),
        completed_at=rnd["closed_at"],
        replayed=replayed,
        authority=authority,
        protocol=rnd["ingress"],
        ingress=rnd["ingress"],
    )


def _attach_supplement(conn, job, rnd, ingress: str, content: str,
                       signature: str | None) -> dict:
    if rnd["status"] not in ("open", "completed"):
        raise HTTPException(409, "该领取轮次已失效，无法补充材料")
    now = time.time()
    # Identity is (round, kind, content).  The same content in a later round
    # is a distinct lawful supplement; the same content through the other
    # protocol's entry point during rollback is the same fact.
    row, deduped = _store_receipt(
        conn, rnd, "supplement", ingress, _key(content),
        {"content": content, "signature": signature},
        now, confirmed=1 if rnd["status"] == "completed" else 0,
    )
    _sighting(conn, row["id"], ingress, now)
    payload = json.loads(row["payload"])
    if payload.get("signature") is None and signature:
        payload["signature"] = signature
        conn.execute(
            "UPDATE round_receipts SET payload=? WHERE id=?",
            (json.dumps(payload, ensure_ascii=False), row["id"]),
        )
    return dict(
        job_id=job["id"],
        task_id=job["id"],
        reference=job["reference"],
        round_id=rnd["id"],
        round_no=rnd["round_no"],
        receipt_id=row["id"],
        kind="supplement",
        content=payload.get("content"),
        signature=payload.get("signature"),
        confirmed=bool(row["confirmed"]),
        deduped=deduped,
        ingests=_ingests(conn, row["id"]),
    )


def _ingests(conn, receipt_id: int) -> list[str]:
    return [
        row["ingress"]
        for row in conn.execute(
            "SELECT ingress FROM receipt_ingests WHERE receipt_id=? ORDER BY ingress",
            (receipt_id,),
        )
    ]


def _receipt_dict(conn, row) -> dict:
    payload = json.loads(row["payload"])
    return dict(
        receipt_id=row["id"],
        kind=row["kind"],
        round_id=row["round_id"],
        ingress=row["ingress"],
        content_key=row["content_key"],
        content=payload.get("content"),
        result=payload.get("result"),
        summary=payload.get("summary"),
        signature=payload.get("signature"),
        confirmed=bool(row["confirmed"]),
        effective=bool(row["effective"]),
        received_at=row["received_at"],
        ingests=_ingests(conn, row["id"]),
    )


def _case_file(conn, job) -> dict:
    rounds = []
    for rnd in _rounds(conn, job["id"]):
        receipts = [_receipt_dict(conn, r) for r in _receipts(conn, rnd["id"])]
        rounds.append(dict(
            round_id=rnd["id"],
            round_no=rnd["round_no"],
            site=rnd["site"],
            ingress=rnd["ingress"],
            status=rnd["status"],
            token=rnd["token"],
            opened_at=rnd["opened_at"],
            lease_until=rnd["lease_until"],
            closed_at=rnd["closed_at"],
            result=rnd["result"],
            summary=rnd["summary"],
            completion=next(
                (r for r in receipts if r["kind"] == "completion"), None
            ),
            supplements=[r for r in receipts if r["kind"] == "supplement"],
        ))

    completed = [r for r in rounds if r["status"] == "completed"]
    effective = max(
        completed, key=lambda r: (r["closed_at"] or 0, r["round_no"]),
        default=None,
    )
    event = conn.execute(
        "SELECT * FROM round_events WHERE job_id=? AND kind='reopen' "
        "ORDER BY at DESC LIMIT 1",
        (job["id"],),
    ).fetchone()
    return dict(
        job_id=job["id"],
        task_id=job["id"],
        reference=job["reference"],
        message=job["message"],
        state=public(job)["state"],
        rounds=rounds,
        effective_completion=effective["completion"] if effective else None,
        effective_supplements=effective["supplements"] if effective else [],
        reopened_at=event["at"] if event else None,
        reopened_by=event["actor"] if event else None,
    )
