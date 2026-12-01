"""队列核心：表结构、领取/确认/租约/容量规则。

设计要点（热点积压下领取复杂度与积压长度无关）
------------------------------------------------

每个命名空间的占位是 ``req_ns`` 中按 ``seq`` 排序的一条记录；该命名空间
当前最靠前的未完成请求记为「队头」。一个请求能被立即领取，当且仅当它在
*每一个* 涉及的命名空间中都是队头（共享该命名空间的前项全部完成并释放了
占位）。

领取时只扫描 ``namespaces``（命名空间集合，行数固定且很小），通过
``(namespace, seq)`` 索引逐条定位各命名空间的队头请求，因此候选请求检查数
的上界是命名空间数量，与某个命名空间内积压了多少条请求无关。
"""

from __future__ import annotations

import json
import os
import sqlite3
import threading
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Iterable, Optional, Sequence

SCHEMA_VERSION = 1

_SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS namespaces (
    name        TEXT PRIMARY KEY,
    max_pending INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS requests (
    id         TEXT PRIMARY KEY,
    seq        INTEGER NOT NULL UNIQUE,
    payload    TEXT NOT NULL,
    status     TEXT NOT NULL,                 -- pending | leased | done
    enqueued_at REAL NOT NULL,
    lease_until REAL,                         -- 有效租约的到期时刻
    lease_owner TEXT,
    lease_token TEXT,                         -- 本次租约令牌，确认结果时校验
    attempts   INTEGER NOT NULL DEFAULT 0,
    done_at    REAL,
    result     TEXT,                          -- 确认后的结果 JSON
    error      TEXT,
    completed_by TEXT
);

CREATE TABLE IF NOT EXISTS req_ns (
    namespace TEXT NOT NULL,
    seq       INTEGER NOT NULL,
    request_id TEXT NOT NULL REFERENCES requests(id),
    PRIMARY KEY (namespace, seq)
);

-- 按命名空间定位队头（seq 最小的未完成占位）与容量计数。
CREATE INDEX IF NOT EXISTS idx_req_ns_ns_seq ON req_ns(namespace, seq);
-- 由请求反查它占住的全部命名空间。
CREATE INDEX IF NOT EXISTS idx_req_ns_req ON req_ns(request_id);
"""


class QueueError(Exception):
    """队列逻辑错误。"""


class RetryableFull(QueueError):
    """提交时某个相关命名空间已达未完成请求上限；调用方可稍后重试。"""

    def __init__(self, namespaces: Sequence[str]):
        self.namespaces = list(namespaces)
        super().__init__(
            "命名空间已达未完成上限，可重试: " + ", ".join(self.namespaces)
        )


@dataclass
class SubmitResult:
    accepted: bool
    request_id: Optional[str]
    retryable: bool = False
    full_namespaces: list[str] = field(default_factory=list)


@dataclass
class Claim:
    request_id: str
    seq: int
    payload: Any
    namespaces: list[str]
    lease_token: str
    lease_until: float
    attempt: int


@dataclass
class CompleteResult:
    status: str  # confirmed | invalid_lease | unknown
    request_id: str


def _now() -> float:
    return time.time()


class Queue:
    """线程安全的队列句柄；每个线程持有自己的 SQLite 连接。"""

    def __init__(
        self,
        db_path: str,
        *,
        default_namespace_cap: int = 100,
        busy_timeout_ms: int = 30000,
    ):
        self.db_path = db_path
        self.default_namespace_cap = int(default_namespace_cap)
        self.busy_timeout_ms = busy_timeout_ms
        self._local = threading.local()
        self._init_lock = threading.Lock()
        # 进程内诊断计数：一次领取中检查过的候选请求数（上界 = 命名空间数）。
        self.candidate_checks = 0
        # 进程内诊断计数：续租写事务数（每次批量续租计 1，与在途任务数无关），
        # 以及累计被续租的租约行数。
        self.renew_tx_count = 0
        self.renewed_row_count = 0
        self._init_schema()

    # ------------------------------------------------------------------ 连接
    @property
    def conn(self) -> sqlite3.Connection:
        c = getattr(self._local, "conn", None)
        if c is None:
            c = sqlite3.connect(
                self.db_path,
                timeout=self.busy_timeout_ms / 1000.0,
                isolation_level=None,  # 显式事务，自动管理更可控
                check_same_thread=False,
            )
            c.row_factory = sqlite3.Row
            c.execute(f"PRAGMA busy_timeout={int(self.busy_timeout_ms)}")
            c.execute("PRAGMA journal_mode=WAL")
            c.execute("PRAGMA synchronous=NORMAL")
            c.execute("PRAGMA foreign_keys=ON")
            self._local.conn = c
        return c

    def close(self) -> None:
        c = getattr(self._local, "conn", None)
        if c is not None:
            c.close()
            self._local.conn = None

    def _init_schema(self) -> None:
        with self._init_lock:
            c = self.conn
            # 自动提交模式下 executescript 自身即原子提交；
            # 全部 DDL 使用 IF NOT EXISTS，重复执行幂等。
            c.executescript(_SCHEMA)
            c.execute(
                "INSERT OR IGNORE INTO meta(key, value) VALUES('schema_version', ?)",
                (str(SCHEMA_VERSION),),
            )

    # ------------------------------------------------------------- 命名空间
    def set_namespace_cap(self, name: str, max_pending: int) -> None:
        """配置（或创建）命名空间的未完成请求上限。"""
        if max_pending < 1:
            raise ValueError("max_pending 必须 >= 1")
        self.conn.execute(
            "INSERT INTO namespaces(name, max_pending) VALUES(?, ?) "
            "ON CONFLICT(name) DO UPDATE SET max_pending=excluded.max_pending",
            (name, int(max_pending)),
        )

    def _ensure_namespaces(self, namespaces: Sequence[str]) -> None:
        c = self.conn
        for ns in namespaces:
            c.execute(
                "INSERT OR IGNORE INTO namespaces(name, max_pending) VALUES(?, ?)",
                (ns, self.default_namespace_cap),
            )

    # ----------------------------------------------------------------- 提交
    def submit(
        self, namespaces: Sequence[str], payload: Any
    ) -> SubmitResult:
        """提交一项请求。任一相关命名空间满载则整项拒绝（可重试）。"""
        nss = _normalize_namespaces(namespaces)
        c = self.conn
        c.execute("BEGIN IMMEDIATE")
        try:
            self._ensure_namespaces(nss)
            full = self._full_namespaces_locked(c, nss)
            if full:
                c.execute("ROLLBACK")
                return SubmitResult(
                    accepted=False,
                    request_id=None,
                    retryable=True,
                    full_namespaces=full,
                )
            request_id = uuid.uuid4().hex
            now = _now()
            seq_row = c.execute(
                "SELECT COALESCE(MAX(seq), 0) + 1 AS next_seq FROM requests"
            ).fetchone()
            seq = seq_row["next_seq"]
            c.execute(
                "INSERT INTO requests(id, seq, payload, status, enqueued_at) "
                "VALUES(?, ?, ?, 'pending', ?)",
                (request_id, seq, json.dumps(payload, ensure_ascii=False), now),
            )
            c.executemany(
                "INSERT INTO req_ns(namespace, seq, request_id) VALUES(?, ?, ?)",
                [(ns, seq, request_id) for ns in nss],
            )
            c.execute("COMMIT")
            return SubmitResult(accepted=True, request_id=request_id)
        except BaseException:
            c.execute("ROLLBACK")
            raise

    def submit_many(
        self, items: Iterable[tuple[Sequence[str], Any]]
    ) -> list[SubmitResult]:
        """批量提交：逐项走容量规则，全部在同一事务内。

        任一命名空间满载即整体回滚（此前各项也不会落库），返回的列表末尾是
        那条可重试的满载结果；调用方应退避后重试整批。
        """
        normalized = [
            (_normalize_namespaces(nss), payload) for nss, payload in items
        ]
        c = self.conn
        results: list[SubmitResult] = []
        c.execute("BEGIN IMMEDIATE")
        try:
            all_nss = sorted({ns for nss, _ in normalized for ns in nss})
            self._ensure_namespaces(all_nss)
            seq_row = c.execute(
                "SELECT COALESCE(MAX(seq), 0) AS m FROM requests"
            ).fetchone()
            next_seq = seq_row["m"]
            for nss, payload in normalized:
                full = self._full_namespaces_locked(c, nss)
                if full:
                    c.execute("ROLLBACK")
                    results.append(
                        SubmitResult(
                            accepted=False,
                            request_id=None,
                            retryable=True,
                            full_namespaces=full,
                        )
                    )
                    # 已回滚，后续项无法继续；调用方应按可重试处理整批。
                    return results
                next_seq += 1
                request_id = uuid.uuid4().hex
                c.execute(
                    "INSERT INTO requests(id, seq, payload, status, enqueued_at) "
                    "VALUES(?, ?, ?, 'pending', ?)",
                    (
                        request_id,
                        next_seq,
                        json.dumps(payload, ensure_ascii=False),
                        _now(),
                    ),
                )
                c.executemany(
                    "INSERT INTO req_ns(namespace, seq, request_id) VALUES(?, ?, ?)",
                    [(ns, next_seq, request_id) for ns in nss],
                )
                results.append(
                    SubmitResult(accepted=True, request_id=request_id)
                )
            c.execute("COMMIT")
            return results
        except BaseException:
            c.execute("ROLLBACK")
            raise

    @staticmethod
    def _full_namespaces_locked(
        c: sqlite3.Connection, namespaces: Sequence[str]
    ) -> list[str]:
        full: list[str] = []
        for ns in namespaces:
            row = c.execute(
                "SELECT n.max_pending, "
                "(SELECT COUNT(*) FROM req_ns r WHERE r.namespace=n.name) AS used "
                "FROM namespaces n WHERE n.name=?",
                (ns,),
            ).fetchone()
            if row["used"] >= row["max_pending"]:
                full.append(ns)
        return full

    # ----------------------------------------------------------------- 领取
    def claim(
        self,
        lease_seconds: float,
        owner: str,
        *,
        lease_token: Optional[str] = None,
    ) -> Optional[Claim]:
        """领取一个可立即执行的就绪请求；没有则返回 None。

        就绪条件：请求在其涉及的每个命名空间都是队头，并且没有有效租约
        （从未被领取，或上一次租约已到期）。
        """
        c = self.conn
        lease_seconds = float(lease_seconds)
        token = lease_token or uuid.uuid4().hex
        while True:
            c.execute("BEGIN IMMEDIATE")
            try:
                now = _now()
                # 只遍历命名空间集合（固定且很小），每个命名空间按索引取队头。
                ns_rows = c.execute(
                    "SELECT name FROM namespaces ORDER BY name"
                ).fetchall()
                candidates: dict[str, int] = {}
                req_seq: dict[str, int] = {}
                checks = 0
                for row in ns_rows:
                    head = c.execute(
                        "SELECT request_id, seq FROM req_ns WHERE namespace=? "
                        "ORDER BY seq LIMIT 1",
                        (row["name"],),
                    ).fetchone()
                    if head is None:
                        continue
                    checks += 1
                    candidates[head["request_id"]] = (
                        candidates.get(head["request_id"], 0) + 1
                    )
                    req_seq.setdefault(head["request_id"], head["seq"])
                self.candidate_checks = checks

                picked: Optional[sqlite3.Row] = None
                picked_nss: list[str] = []
                # 就绪候选按全局入队顺序（seq）挑选，保证 FIFO。
                for request_id, _head_count in sorted(
                    candidates.items(), key=lambda kv: req_seq[kv[0]]
                ):
                    req = c.execute(
                        "SELECT * FROM requests WHERE id=?",
                        (request_id,),
                    ).fetchone()
                    if req is None or req["status"] == "done":
                        continue
                    if req["lease_until"] is not None and req["lease_until"] > now:
                        continue  # 有效租约仍被持有
                    nss = [
                        r["namespace"]
                        for r in c.execute(
                            "SELECT namespace FROM req_ns WHERE request_id=? "
                            "ORDER BY namespace",
                            (request_id,),
                        ).fetchall()
                    ]
                    # 必须在涉及的每个命名空间都是队头。
                    head_count = candidates[request_id]
                    if len(nss) != head_count:
                        continue
                    picked, picked_nss = req, nss
                    break

                if picked is None:
                    c.execute("ROLLBACK")
                    return None

                lease_until = now + lease_seconds
                updated = c.execute(
                    "UPDATE requests SET status='leased', lease_until=?, "
                    "lease_owner=?, lease_token=?, attempts=attempts+1 "
                    "WHERE id=? AND (lease_until IS NULL OR lease_until<=?)",
                    (
                        lease_until,
                        owner,
                        token,
                        picked["id"],
                        now,
                    ),
                ).rowcount
                if updated == 0:
                    # 与其它工作进程竞争失败：重试整个领取过程。
                    c.execute("ROLLBACK")
                    continue
                c.execute("COMMIT")
                return Claim(
                    request_id=picked["id"],
                    seq=picked["seq"],
                    payload=json.loads(picked["payload"]),
                    namespaces=picked_nss,
                    lease_token=token,
                    lease_until=lease_until,
                    attempt=picked["attempts"] + 1,
                )
            except BaseException:
                c.execute("ROLLBACK")
                raise

    # ------------------------------------------------------------- 租约维护
    def renew_leases(
        self,
        renewals: Sequence[tuple[str, str]],
        lease_seconds: float,
    ) -> list[str]:
        """在单条写事务内为同一工作进程的多项在途租约批量续租。

        ``renewals`` 为 ``(request_id, lease_token)`` 序列。仅当令牌仍等于
        当前持有者的令牌、且请求尚未确认（status='leased'）时才会更新到期
        时刻；已换手（令牌变了）或已确认的行被跳过。

        无论在途任务有多少，每个心跳周期只产生一条写事务。
        返回实际被续租成功的 request_id 列表。
        """
        if not renewals:
            return []
        c = self.conn
        now = _now()
        lease_until = now + float(lease_seconds)
        renewed: list[str] = []
        c.execute("BEGIN IMMEDIATE")
        try:
            for request_id, token in renewals:
                rc = c.execute(
                    "UPDATE requests SET lease_until=? "
                    "WHERE id=? AND lease_token=? AND status='leased'",
                    (lease_until, request_id, token),
                ).rowcount
                if rc == 1:
                    renewed.append(request_id)
            c.execute("COMMIT")
        except BaseException:
            c.execute("ROLLBACK")
            raise
        self.renew_tx_count += 1
        self.renewed_row_count += len(renewed)
        return renewed

    def release_lease(self, request_id: str, lease_token: str) -> bool:
        """令牌保护地主动放弃一项租约（任务超时场景）。

        仅把到期时刻置为当前时刻，使其可被立即重新领取；请求本身、入队
        顺序（seq）与全部命名空间占位保持不变。令牌不匹配（租约已换手）
        时不做任何改动，返回 False。
        """
        c = self.conn
        c.execute("BEGIN IMMEDIATE")
        try:
            rc = c.execute(
                "UPDATE requests SET lease_until=? "
                "WHERE id=? AND lease_token=? AND status='leased'",
                (_now(), request_id, lease_token),
            ).rowcount
            c.execute("COMMIT")
            return rc == 1
        except BaseException:
            c.execute("ROLLBACK")
            raise

    # ------------------------------------------------------------- 结果确认
    def complete(
        self,
        request_id: str,
        lease_token: str,
        result: Any = None,
        *,
        error: Optional[str] = None,
        completed_by: Optional[str] = None,
    ) -> CompleteResult:
        """确认结果。只有持有当前有效租约的尝试才能确认。

        确认与「释放全部命名空间占位」在同一事务内完成。
        """
        c = self.conn
        c.execute("BEGIN IMMEDIATE")
        try:
            row = c.execute(
                "SELECT status, lease_until, lease_token FROM requests WHERE id=?",
                (request_id,),
            ).fetchone()
            if row is None:
                c.execute("ROLLBACK")
                return CompleteResult("unknown", request_id)
            if row["status"] == "done":
                c.execute("ROLLBACK")
                return CompleteResult("confirmed", request_id)
            now = _now()
            if (
                row["lease_token"] != lease_token
                or row["lease_until"] is None
                or row["lease_until"] <= now
            ):
                c.execute("ROLLBACK")
                return CompleteResult("invalid_lease", request_id)

            c.execute(
                "UPDATE requests SET status='done', done_at=?, result=?, "
                "error=?, completed_by=? WHERE id=?",
                (
                    now,
                    None if result is None else json.dumps(
                        result, ensure_ascii=False
                    ),
                    error,
                    completed_by,
                    request_id,
                ),
            )
            # 确认后才释放该请求在全部命名空间中的占位。
            c.execute("DELETE FROM req_ns WHERE request_id=?", (request_id,))
            c.execute("COMMIT")
            return CompleteResult("confirmed", request_id)
        except BaseException:
            c.execute("ROLLBACK")
            raise

    # ----------------------------------------------------------------- 查询
    def get(self, request_id: str) -> Optional[dict[str, Any]]:
        """查询请求；构建端只把 confirmed=True 的结果作为准。"""
        row = self.conn.execute(
            "SELECT * FROM requests WHERE id=?", (request_id,)
        ).fetchone()
        if row is None:
            return None
        confirmed = row["status"] == "done"
        return {
            "request_id": row["id"],
            "seq": row["seq"],
            "status": row["status"],  # pending | leased | done
            "confirmed": confirmed,
            "attempts": row["attempts"],
            "enqueued_at": row["enqueued_at"],
            "lease_until": row["lease_until"],
            "lease_owner": row["lease_owner"],
            "done_at": row["done_at"],
            "result": json.loads(row["result"]) if row["result"] else None,
            "error": row["error"],
            "completed_by": row["completed_by"],
        }

    def list_namespaces(self) -> list[dict[str, Any]]:
        rows = self.conn.execute(
            "SELECT n.name, n.max_pending, "
            "(SELECT COUNT(*) FROM req_ns r WHERE r.namespace=n.name) AS pending "
            "FROM namespaces n ORDER BY n.name"
        ).fetchall()
        return [dict(r) for r in rows]

    def stats(self) -> dict[str, Any]:
        c = self.conn
        counts = {
            r["status"]: r["n"]
            for r in c.execute(
                "SELECT status, COUNT(*) AS n FROM requests GROUP BY status"
            ).fetchall()
        }
        return {
            "total": sum(counts.values()),
            "pending": counts.get("pending", 0),
            "leased": counts.get("leased", 0),
            "done": counts.get("done", 0),
            "namespaces": self.list_namespaces(),
            "last_claim_candidate_checks": self.candidate_checks,
        }

    def wait_for(
        self,
        request_id: str,
        timeout: float = 30.0,
        poll_interval: float = 0.05,
    ) -> Optional[dict[str, Any]]:
        """轮询直到请求被确认或超时。"""
        deadline = _now() + timeout
        while True:
            info = self.get(request_id)
            if info is None:
                return None
            if info["confirmed"]:
                return info
            if _now() >= deadline:
                return info
            time.sleep(poll_interval)


def _normalize_namespaces(namespaces: Sequence[str]) -> list[str]:
    if not namespaces:
        raise ValueError("每项请求至少声明一个命名空间")
    nss = [str(ns) for ns in namespaces]
    if any(not ns.strip() for ns in nss):
        raise ValueError("命名空间名称不能为空")
    # 去重但保持稳定顺序。
    seen: set[str] = set()
    unique: list[str] = []
    for ns in nss:
        if ns not in seen:
            seen.add(ns)
            unique.append(ns)
    return unique
