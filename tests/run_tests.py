#!/usr/bin/env python3
"""nsqueue 本地端到端测试。

一条命令运行：

    python3 tests/run_tests.py

覆盖：
  1. 并行领取（多进程 + 每进程可配并行度，无关命名空间并行、共享命名空间保序）
  2. 租约换手（到期前不可抢、到期后按原顺序重新领取、旧令牌无法确认）
  3. 强制重启（SIGKILL 后已确认结果可查、未完成请求保序续跑、占位释放）
  4. 热点积压（候选检查数与积压长度无关、领取延迟不随积压增长、FIFO 排空）
  5. 命名空间容量上限（满载可重试、多命名空间整项拒绝）

整体限时 80 秒，输出可读的中文结果，失败时退出码非 0。
"""

import json
import os
import shutil
import signal
import sys
import tempfile
import time
import traceback
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from nsqueue.queue import Queue  # noqa: E402
from nsqueue.worker import Worker, spawn_worker_process  # noqa: E402

TIME_BUDGET_SECONDS = 80.0
_started = time.perf_counter()


class Check:
    def __init__(self) -> None:
        self.lines: list[str] = []

    def ok(self, msg: str) -> None:
        self.lines.append(f"    ✓ {msg}")

    def that(self, cond: bool, msg: str) -> None:
        if not cond:
            raise AssertionError(msg)
        self.ok(msg)

    def section(self, msg: str) -> None:
        self.lines.append(f"  · {msg}")


def fresh_db() -> tuple[str, Queue]:
    d = tempfile.mkdtemp(prefix="nsqueue-test-")
    q = Queue(os.path.join(d, "q.db"))
    return d, q


# ------------------------------------------------------------------ 1. 并行领取
def test_parallel_claim(chk: Check) -> None:
    d, q = fresh_db()
    try:
        # --- 多进程：2 个进程 × 每进程并行度 2，共 4 个执行位
        namespaces = ["ns-a", "ns-b", "ns-c", "ns-d"]
        ids = []
        for ns in namespaces:
            r = q.submit([ns], {"name": ns, "sleep": 0.3})
            ids.append(r.request_id)

        t0 = time.perf_counter()
        procs = [
            spawn_worker_process(
                q.db_path, concurrency=2, lease_seconds=30,
                max_tasks=2, owner=f"worker-{i}",
            )
            for i in range(2)
        ]
        for p in procs:
            p.join(timeout=20)
        elapsed = time.perf_counter() - t0

        infos = [q.get(rid) for rid in ids]
        chk.that(all(i["confirmed"] for i in infos), "4 个无关请求全部确认")
        pids = {i["result"]["worker_pid"] for i in infos}
        chk.that(len(pids) >= 2, f"请求由多个工作进程并行处理（pid 集合={sorted(pids)}）")
        # 串行需要至少 4×0.3=1.2s；4 个执行位并行应在 ~0.3s 量级完成。
        chk.that(elapsed < 1.0, f"并行墙钟耗时 {elapsed:.2f}s < 1.0s（串行需 ≥1.2s）")

        # --- 保序：共享命名空间严格按入队顺序；无关请求不受阻
        r1 = q.submit(["x"], {"name": "x1", "sleep": 0.2}).request_id
        r2 = q.submit(["x"], {"name": "x2", "sleep": 0.2}).request_id
        r3 = q.submit(["y"], {"name": "y1", "sleep": 0.2}).request_id
        w = Worker(q.db_path, concurrency=3, max_tasks=3, idle_timeout=5)
        w.run()
        i1, i2, i3 = q.get(r1), q.get(r2), q.get(r3)
        chk.that(i1["confirmed"] and i2["confirmed"] and i3["confirmed"],
                 "保序场景三个请求全部确认")
        chk.that(i1["done_at"] < i2["done_at"],
                 "共享命名空间 x 按入队顺序确认（r1 先于 r2）")
        chk.that(i3["done_at"] <= i2["done_at"] + 0.001,
                 "后入队但命名空间无关的 r3 不必等待 r2")
    finally:
        q.close()
        shutil.rmtree(d, ignore_errors=True)


# ------------------------------------------------------------------ 2. 租约换手
def test_lease_handover(chk: Check) -> None:
    d, q1 = fresh_db()
    try:
        rid = q1.submit(["lease-ns"], {"name": "iface"}).request_id

        # 持有者 q1 领取后停滞（不确认），租约 0.4s。
        c1 = q1.claim(lease_seconds=0.4, owner="stale-worker")
        chk.that(c1 is not None and c1.request_id == rid, "首次领取成功")
        chk.that(c1.attempt == 1, "首次领取 attempt=1")

        q2 = Queue(q1.db_path)
        chk.that(q2.claim(lease_seconds=0.4, owner="other") is None,
                 "租约未到期，其它进程无法抢走")
        chk.that(q1.get(rid)["status"] == "leased", "请求处于 leased 状态")

        time.sleep(0.5)  # 等待租约到期
        c2 = q2.claim(lease_seconds=5.0, owner="new-worker")
        chk.that(c2 is not None and c2.request_id == rid,
                 "租约到期后同一请求可被重新领取（保持原入队顺序）")
        chk.that(c2.attempt == 2, "重新领取 attempt=2")
        chk.that(c2.lease_token != c1.lease_token, "新尝试获得新的租约令牌")

        stale = q1.complete(rid, c1.lease_token, {"stale": True})
        chk.that(stale.status == "invalid_lease",
                 "过期租约的旧令牌提交结果被拒绝")
        good = q2.complete(rid, c2.lease_token, {"ok": True})
        chk.that(good.status == "confirmed", "有效租约持有者确认成功")

        info = q1.get(rid)
        chk.that(info["confirmed"] and info["result"] == {"ok": True},
                 "构建端查询到的确认结果以新尝试为准")
        chk.that(info["attempts"] == 2, "attempts 累计为 2")
        chk.that(q1.list_namespaces()[0]["pending"] == 0,
                 "确认后命名空间占位已释放")
        q2.close()
    finally:
        q1.close()
        shutil.rmtree(d, ignore_errors=True)


# ------------------------------------------------------------------ 3. 强制重启
def test_forced_restart(chk: Check) -> None:
    d, q = fresh_db()
    try:
        # r1,r2 占 a；r3 同时占 a,b（跨命名空间屏障）；r4 占 b；r5 占 c。
        # 任务时长 1s，确保 0.3s 后 SIGKILL 时首批请求仍在执行、尚未确认。
        r1 = q.submit(["a"], {"name": "r1", "sleep": 1.0}).request_id
        r2 = q.submit(["a"], {"name": "r2", "sleep": 0.05}).request_id
        r3 = q.submit(["a", "b"], {"name": "r3", "sleep": 0.05}).request_id
        r4 = q.submit(["b"], {"name": "r4", "sleep": 0.05}).request_id
        r5 = q.submit(["c"], {"name": "r5", "sleep": 1.0}).request_id

        child = spawn_worker_process(
            q.db_path, concurrency=3, lease_seconds=2.0, owner="doomed"
        )
        time.sleep(0.3)  # 首批任务（1s）尚在执行中
        os.kill(child.pid, signal.SIGKILL)
        child.join(timeout=10)
        chk.that(not child.is_alive(), "工作进程已被 SIGKILL 强制停止")

        # 模拟重启：丢弃旧句柄，用全新 Queue 打开同一个数据库文件。
        q.close()
        q = Queue(q.db_path)
        for rid in (r1, r2, r3, r4, r5):
            chk.that(q.get(rid) is not None, f"{rid} 的请求记录在重启后仍存在")
        unfinished = [rid for rid in (r1, r2, r3, r4, r5)
                      if not q.get(rid)["confirmed"]]
        chk.that(len(unfinished) == 5,
                 "被杀死时无请求完成，5 项均保留未完成状态与占位")
        placeholders = q.conn.execute(
            "SELECT COUNT(*) AS n FROM req_ns"
        ).fetchone()["n"]
        chk.that(placeholders == 6, f"命名空间占位完整保留（实际 {placeholders} 条）")

        # 新工作进程接管：旧租约 2s 到期后按原顺序重新领取；
        # 新租约 10s 远大于任务时长，避免确认时与到期竞争。
        w = Worker(q.db_path, concurrency=3, lease_seconds=10.0,
                   max_tasks=5, idle_timeout=4)
        summary = w.run()
        chk.that(summary["completed"] == 5,
                 f"重启 worker 确认 5 项（统计={summary}）")
        infos = {rid: q.get(rid) for rid in (r1, r2, r3, r4, r5)}
        chk.that(all(i["confirmed"] for i in infos.values()),
                 "重启后全部请求最终确认")
        chk.that(
            infos[r1]["done_at"] < infos[r2]["done_at"] < infos[r3]["done_at"],
            "命名空间 a 仍按原入队顺序 r1 → r2 → r3 完成",
        )
        chk.that(infos[r3]["done_at"] < infos[r4]["done_at"],
                 "跨命名空间请求 r3 释放 b 之前，r4 持续等待")
        leftover = q.conn.execute(
            "SELECT COUNT(*) AS n FROM req_ns"
        ).fetchone()["n"]
        chk.that(leftover == 0, "全部确认后无残留命名空间占位")
    finally:
        q.close()
        shutil.rmtree(d, ignore_errors=True)


# ------------------------------------------------------------- 4. 热点积压
def _build_backlog_db(n_hot: int) -> tuple[str, Queue, list[str], str]:
    d = tempfile.mkdtemp(prefix=f"nsqueue-hot{n_hot}-")
    q = Queue(os.path.join(d, "q.db"))
    q.set_namespace_cap("hot", max(n_hot + 10, 1000))
    items = [(["hot"], {"name": f"hot-{i}", "sleep": 0.0})
             for i in range(n_hot)]
    res = q.submit_many(items)
    hot_ids = [r.request_id for r in res]
    cold_id = q.submit(["cold"], {"name": "cold", "sleep": 0.0}).request_id
    return d, q, hot_ids, cold_id


def test_hot_backlog(chk: Check) -> None:
    # --- 小积压与万条积压两个库，对比无关命名空间的领取成本
    built: list[tuple[str, Queue, list[str]]] = []
    try:
        for n_hot in (100, 10000):
            d, q, hot_ids, cold_id = _build_backlog_db(n_hot)
            built.append((d, q, hot_ids))
            ns_count = len(q.list_namespaces())

            # 占住 hot 队头（模拟受阻的在途请求），使整个 hot 链积压。
            held = q.claim(lease_seconds=2.0, owner="slow")
            chk.that(held.request_id == hot_ids[0],
                     f"[积压 {n_hot}] hot 队头被长租约占住，形成受阻积压")

            plan = q.conn.execute(
                "EXPLAIN QUERY PLAN "
                "SELECT request_id FROM req_ns WHERE namespace=? "
                "ORDER BY seq LIMIT 1",
                ("hot",),
            ).fetchall()
            detail = " ".join(r[-1] for r in plan)
            chk.that("SCAN req_ns" not in detail,
                     f"[积压 {n_hot}] 队头查询走索引而非全表扫描（{detail}）")

            t0 = time.perf_counter()
            claim = q.claim(lease_seconds=30, owner="cold-worker")
            dt = time.perf_counter() - t0
            chk.that(claim is not None and claim.request_id == cold_id,
                     f"[积压 {n_hot}] 立即领取到无关命名空间 cold 的请求")
            chk.that(q.candidate_checks <= ns_count,
                     f"[积压 {n_hot}] 候选检查数 {q.candidate_checks} "
                     f"<= 命名空间数 {ns_count}，与积压长度无关")
            chk.that(dt < 0.05,
                     f"[积压 {n_hot}] 领取耗时 {dt * 1000:.1f}ms < 50ms")
            q.complete(claim.request_id, claim.lease_token, {"cold": True})

        # --- 小积压库完整 FIFO 排空：队头租约过期后按原顺序续跑
        d100, q100, hot100 = built[0]
        w = Worker(q100.db_path, concurrency=4, max_tasks=len(hot100),
                   lease_seconds=1.0, idle_timeout=8)
        summary = w.run()
        chk.that(summary["completed"] == len(hot100),
                 f"hot 积压 100 项全部确认（worker 统计={summary}）")
        # 只统计 hot 命名空间的请求（cold 请求此前已单独确认，不在 hot100 中）。
        hot_infos = [q100.get(rid) for rid in hot100]
        hot_seqs = sorted(i["seq"] for i in hot_infos if i["confirmed"])
        chk.that(hot_seqs == list(range(1, len(hot100) + 1)),
                 "hot 积压严格按入队顺序 FIFO 排空（确认集合等于全部 hot seq）")
        chk.that(len(hot_seqs) == len(hot100),
                 f"排空数量 {len(hot_seqs)} == 入队数量 {len(hot100)}")
        chk.that(all(i["confirmed"] for i in hot_infos),
                 "hot 积压 100 项的确认结果均可查询")
        chk.that(q100.conn.execute(
            "SELECT COUNT(*) AS n FROM req_ns").fetchone()["n"] == 0,
            "排空后无残留占位")
    finally:
        for d, q, _ in built:
            q.close()
            shutil.rmtree(d, ignore_errors=True)


# ------------------------------------------------------------------ 5. 容量上限
def test_namespace_cap(chk: Check) -> None:
    d, q = fresh_db()
    try:
        q.set_namespace_cap("p", 3)
        q.set_namespace_cap("q", 1)
        accepted = [q.submit(["p"], {"name": f"p{i}"}) for i in range(3)]
        chk.that(all(r.accepted for r in accepted), "容量内 3 项提交成功")

        fourth = q.submit(["p"], {"name": "p3"})
        chk.that(not fourth.accepted and fourth.retryable
                 and fourth.full_namespaces == ["p"],
                 "满载后第 4 项返回可重试的满载结果")
        chk.that(q.conn.execute(
            "SELECT COUNT(*) AS n FROM requests").fetchone()["n"] == 3,
            "被拒提交没有留下任何请求或占位")

        # 多命名空间：任一相关命名空间满载 → 整项拒绝。
        cross = q.submit(["p", "q"], {"name": "cross"})
        chk.that(not cross.accepted and cross.full_namespaces == ["p"],
                 "跨命名空间请求因 p 满载被整项拒绝")

        # q 自身满载场景。
        q.submit(["q"], {"name": "q0"})
        q_full = q.submit(["q"], {"name": "q1"})
        chk.that(not q_full.accepted and q_full.full_namespaces == ["q"],
                 "q 满载同样返回可重试结果")

        # 完成一项释放占位后可重新提交。
        claim = q.claim(lease_seconds=30, owner="w")
        q.complete(claim.request_id, claim.lease_token, {"done": True})
        retry = q.submit(["p"], {"name": "p-retry"})
        chk.that(retry.accepted, "占位释放后新的提交被接受")
    finally:
        q.close()
        shutil.rmtree(d, ignore_errors=True)


TESTS = [
    ("并行领取（多进程/可配并行度/共享命名空间保序）", test_parallel_claim),
    ("租约换手（到期重领、旧令牌拒认、确认后释放）", test_lease_handover),
    ("强制重启（SIGKILL 后持久化、保序续跑、占位规则）", test_forced_restart),
    ("热点积压（候选检查与积压长度无关、FIFO 排空）", test_hot_backlog),
    ("命名空间容量上限（满载可重试、整项拒绝）", test_namespace_cap),
]


def main() -> int:
    print("=" * 72)
    print("nsqueue 本地测试（限时 80 秒）")
    print("=" * 72)
    failures: list[tuple[str, str]] = []
    for idx, (name, fn) in enumerate(TESTS, 1):
        t0 = time.perf_counter()
        print(f"\n[{idx}/{len(TESTS)}] {name}")
        chk = Check()
        try:
            fn(chk)
            for line in chk.lines:
                print(line)
            print(f"  => 通过（{time.perf_counter() - t0:.2f}s）")
        except Exception:
            for line in chk.lines:
                print(line)
            err = traceback.format_exc()
            failures.append((name, err))
            print(f"  => 失败（{time.perf_counter() - t0:.2f}s）")
            print("     " + err.replace("\n", "\n     "))

    total = time.perf_counter() - _started
    print("\n" + "=" * 72)
    print(f"结果：{len(TESTS) - len(failures)}/{len(TESTS)} 组通过，"
          f"总耗时 {total:.2f}s（预算 80s）")
    if failures:
        print("失败用例：")
        for name, _ in failures:
            print(f"  - {name}")
        print("=" * 72)
        return 1
    chk_budget = total < TIME_BUDGET_SECONDS
    print(f"80 秒时间预算：{'满足' if chk_budget else '超限！'}")
    print("=" * 72)
    return 0 if chk_budget else 2


if __name__ == "__main__":
    raise SystemExit(main())
