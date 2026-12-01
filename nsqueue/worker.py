"""工作进程：领取租约、执行模拟生成任务、确认结果。

支持两种用法：

* :class:`Worker` —— 在当前进程/线程内运行（测试与嵌入式使用）；
* :func:`worker_main` / ``python -m nsqueue worker`` —— 独立进程，
  可启动多个进程处理互不相关的就绪请求。

每个进程的并行度 ``concurrency`` 可配置：内部维护固定数量的执行位，
只有出现空闲执行位时才去领取一个可立即执行的请求。
"""

from __future__ import annotations

import argparse
import json
import multiprocessing as mp
import os
import random
import signal
import threading
import time
from typing import Any, Callable, Optional

from .queue import Claim, CompleteResult, Queue

# 模拟任务类型：接收 payload，返回结果字典。
TaskFn = Callable[[dict[str, Any]], dict[str, Any]]


def mock_generate_task(payload: dict[str, Any]) -> dict[str, Any]:
    """内置模拟「接口描述生成」任务。

    根据 payload 中的 ``sleep`` / ``jitter`` / ``fail_rate`` 模拟耗时与随机失败，
    返回一份确定性的接口描述结构。
    """
    sleep_s = float(payload.get("sleep", 0.05))
    jitter = float(payload.get("jitter", 0.0))
    if jitter > 0:
        sleep_s += random.random() * jitter
    if sleep_s > 0:
        time.sleep(sleep_s)

    fail_rate = float(payload.get("fail_rate", 0.0))
    if random.random() < fail_rate:
        raise RuntimeError("模拟生成失败（fail_rate 命中）")

    name = payload.get("name", "interface")
    namespaces = payload.get("namespaces", [])
    return {
        "interface": name,
        "description": f"模拟生成的接口描述: {name}",
        "operations": [
            {"name": "Get", "method": "GET", "path": f"/{name}"},
            {"name": "Create", "method": "POST", "path": f"/{name}"},
        ],
        "namespaces": list(namespaces),
        "generated_at": time.time(),
        "worker_pid": os.getpid(),
    }


class Worker:
    """固定并行度的工作循环；可在多线程或多进程中各自实例化。"""

    def __init__(
        self,
        db_path: str,
        *,
        concurrency: int = 1,
        lease_seconds: float = 30.0,
        poll_interval: float = 0.05,
        owner: Optional[str] = None,
        task_fn: TaskFn = mock_generate_task,
        idle_timeout: Optional[float] = None,
        max_tasks: Optional[int] = None,
    ):
        if concurrency < 1:
            raise ValueError("concurrency 必须 >= 1")
        self.db_path = db_path
        self.concurrency = concurrency
        self.lease_seconds = lease_seconds
        self.poll_interval = poll_interval
        self.owner = owner or f"pid-{os.getpid()}"
        self.task_fn = task_fn
        self.idle_timeout = idle_timeout
        self.max_tasks = max_tasks
        self._stop = threading.Event()
        self._slots = threading.BoundedSemaphore(concurrency)
        self.claimed = 0
        self.completed = 0  # 只统计真正确认的请求（换手重试不重复计数）
        self.confirmed = 0
        self.failed = 0

    def stop(self, *_args: Any) -> None:
        self._stop.set()

    def run(self) -> dict[str, int]:
        queue = Queue(self.db_path)
        if threading.current_thread() is threading.main_thread():
            signal.signal(signal.SIGTERM, self.stop)
            signal.signal(signal.SIGINT, self.stop)
        threads: list[threading.Thread] = []
        # 仅当队列中已无未完成请求时才视为空闲；等待租约到期不算空闲。
        idle_since: Optional[float] = None
        while not self._stop.is_set():
            if self.max_tasks is not None and self.completed >= self.max_tasks:
                break
            if not self._slots.acquire(timeout=self.poll_interval):
                continue  # 没有空闲执行位：不领取任何请求
            claim = queue.claim(self.lease_seconds, self.owner)
            if claim is None:
                self._slots.release()
                if self.idle_timeout is not None:
                    backlog = queue.conn.execute(
                        "SELECT COUNT(*) AS n FROM req_ns"
                    ).fetchone()["n"]
                    if backlog == 0:
                        if idle_since is None:
                            idle_since = time.time()
                        elif time.time() - idle_since >= self.idle_timeout:
                            break
                    else:
                        idle_since = None  # 仍有在途/受阻请求，持续等待
                time.sleep(self.poll_interval)
                continue
            idle_since = None
            self.claimed += 1
            t = threading.Thread(
                target=self._run_one, args=(queue, claim), daemon=True
            )
            t.start()
            threads.append(t)
            threads = [x for x in threads if x.is_alive()]
        for t in threads:
            t.join()
        queue.close()
        return {
            "claimed": self.claimed,
            "completed": self.completed,
            "confirmed": self.confirmed,
            "failed": self.failed,
        }

    def _run_one(self, queue: Queue, claim: Claim) -> None:
        task_error: Optional[str] = None
        try:
            result = self.task_fn(claim.payload)
        except Exception as exc:
            result = None
            task_error = f"{type(exc).__name__}: {exc}"
        try:
            outcome = queue.complete(
                claim.request_id,
                claim.lease_token,
                result,
                error=task_error,
                completed_by=self.owner,
            )
            if outcome.status == "confirmed":
                self.completed += 1
                if task_error is None:
                    self.confirmed += 1
                else:
                    self.failed += 1
            # invalid_lease：租约已换手，本尝试结果被拒绝，由新持有者负责。
        finally:
            self._slots.release()


# --------------------------------------------------------------------- 多进程
def _worker_entry(
    db_path: str,
    concurrency: int,
    lease_seconds: float,
    poll_interval: float,
    idle_timeout: Optional[float],
    max_tasks: Optional[int],
    owner: str,
) -> None:
    # 子进程内重新播种，避免各进程的随机序列完全相同。
    random.seed()
    w = Worker(
        db_path,
        concurrency=concurrency,
        lease_seconds=lease_seconds,
        poll_interval=poll_interval,
        idle_timeout=idle_timeout,
        max_tasks=max_tasks,
        owner=owner,
    )
    w.run()


def spawn_worker_process(
    db_path: str,
    *,
    concurrency: int = 1,
    lease_seconds: float = 30.0,
    poll_interval: float = 0.05,
    idle_timeout: Optional[float] = None,
    max_tasks: Optional[int] = None,
    owner: Optional[str] = None,
) -> mp.Process:
    owner = owner or f"pid-child"
    p = mp.Process(
        target=_worker_entry,
        args=(
            db_path,
            concurrency,
            lease_seconds,
            poll_interval,
            idle_timeout,
            max_tasks,
            owner,
        ),
        daemon=True,
    )
    p.start()
    return p


# ------------------------------------------------------------------------ CLI
def _build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="python -m nsqueue")
    sub = p.add_subparsers(dest="cmd", required=True)

    s = sub.add_parser("submit", help="提交一项生成请求")
    s.add_argument("--db", required=True)
    s.add_argument("--namespace", "-n", action="append", required=True,
                   help="涉及的命名空间，可重复传入")
    s.add_argument("--payload", default="{}", help="JSON 字符串或 @文件路径")

    g = sub.add_parser("get", help="查询请求结果")
    g.add_argument("--db", required=True)
    g.add_argument("request_id")

    w = sub.add_parser("worker", help="启动一个工作进程")
    w.add_argument("--db", required=True)
    w.add_argument("--concurrency", "-j", type=int, default=1)
    w.add_argument("--lease-seconds", type=float, default=30.0)
    w.add_argument("--poll-interval", type=float, default=0.05)
    w.add_argument("--idle-timeout", type=float, default=None,
                   help="连续空闲多久后自动退出（秒）")
    w.add_argument("--max-tasks", type=int, default=None)

    cap = sub.add_parser("set-cap", help="配置命名空间未完成上限")
    cap.add_argument("--db", required=True)
    cap.add_argument("namespace")
    cap.add_argument("max_pending", type=int)

    st = sub.add_parser("stats", help="输出队列统计")
    st.add_argument("--db", required=True)
    return p


def _load_payload(raw: str) -> Any:
    if raw.startswith("@"):
        with open(raw[1:], "r", encoding="utf-8") as f:
            return json.load(f)
    return json.loads(raw)


def main(argv: Optional[list[str]] = None) -> int:
    args = _build_parser().parse_args(argv)
    queue = Queue(args.db)
    try:
        if args.cmd == "submit":
            payload = _load_payload(args.payload)
            if isinstance(payload, dict):
                payload.setdefault("namespaces", list(args.namespace))
            res = queue.submit(args.namespace, payload)
            print(json.dumps(res.__dict__, ensure_ascii=False, indent=2))
            return 0 if res.accepted else 2  # 2 = 可重试的满载
        if args.cmd == "get":
            info = queue.get(args.request_id)
            if info is None:
                print(json.dumps({"error": "unknown request"},
                                 ensure_ascii=False))
                return 1
            print(json.dumps(info, ensure_ascii=False, indent=2))
            return 0
        if args.cmd == "set-cap":
            queue.set_namespace_cap(args.namespace, args.max_pending)
            print(json.dumps({"namespace": args.namespace,
                              "max_pending": args.max_pending},
                             ensure_ascii=False))
            return 0
        if args.cmd == "stats":
            print(json.dumps(queue.stats(), ensure_ascii=False, indent=2))
            return 0
        if args.cmd == "worker":
            w = Worker(
                args.db,
                concurrency=args.concurrency,
                lease_seconds=args.lease_seconds,
                poll_interval=args.poll_interval,
                idle_timeout=args.idle_timeout,
                max_tasks=args.max_tasks,
            )
            summary = w.run()
            print(json.dumps(summary, ensure_ascii=False))
            return 0
    finally:
        queue.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
