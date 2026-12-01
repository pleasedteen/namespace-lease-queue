"""工作进程：领取租约、执行模拟生成任务、确认结果。

支持两种用法：

* :class:`Worker` —— 在当前进程/线程内运行（测试与嵌入式使用）；
* :func:`worker_main` / ``python -m nsqueue worker`` —— 独立进程，
  可启动多个进程处理互不相关的就绪请求。

每个进程的并行度 ``concurrency`` 可配置：内部维护固定数量的执行位，
只有出现空闲执行位时才去领取一个可立即执行的请求。

长任务模式（``long_task=True`` 或 CLI ``--long-task``）额外提供：

* 心跳线程在单条写事务内批量续租全部在途租约（事务数与在途任务数无关）；
* 任务超过 ``max_task_seconds`` 时被 :class:`TaskTimeout` 实际中断、
  令牌保护地失效租约并腾出执行位，请求留原位、占位不释放；
* 任务等待应使用 :func:`interruptible_sleep`，超时才能实时生效。
"""

from __future__ import annotations

import argparse
import ctypes
import json
import multiprocessing as mp
import os
import random
import signal
import threading
import time
from dataclasses import dataclass
from typing import Any, Callable, Optional

from .queue import Claim, CompleteResult, Queue

# 模拟任务类型：接收 payload，返回结果字典。
TaskFn = Callable[[dict[str, Any]], dict[str, Any]]

# 显式声明 C 函数签名：64 位平台上默认 restype=c_int 会把返回的指针截断，
# 导致 PyThreadState_SetAsyncExc 的返回值不可信（异常静默不生效）。
_PyThreadState_SetAsyncExc = ctypes.pythonapi.PyThreadState_SetAsyncExc
_PyThreadState_SetAsyncExc.argtypes = [ctypes.c_long, ctypes.py_object]
_PyThreadState_SetAsyncExc.restype = ctypes.c_int


class TaskTimeout(BaseException):
    """长任务超过配置上限时，被看门狗注入任务线程的超时异常。

    继承 BaseException 而非 Exception：任务函数通常只捕获 Exception，
    不会把超时静默吞掉，保证超时能正常展开栈并腾出执行位。
    """


# 单次可中断等待的切片长度：切片越短，超时中断的最坏延迟越低。
_INTERRUPTIBLE_SLICE = 0.05


def interruptible_sleep(seconds: float) -> None:
    """可被看门狗实时中断的等待。

    直接调用 :func:`time.sleep` 时长较长时，线程阻塞在 C 层，
    :func:`PyThreadState_SetAsyncExc` 投递的异常要等 sleep 自然结束才会
    在字节码边界生效，超时无法实时停掉任务。这里把长等待切成短切片，
    每个切片都是一次 Python 级调用，使注入的 :class:`TaskTimeout` 能在
    至多一个切片（约 50ms）内展开。内置模拟任务使用本函数；接入真实
    生成器时，内部的等待/轮询也应改用它（或等价的可中断等待）。
    """
    end = time.monotonic() + float(seconds)
    while True:
        remaining = end - time.monotonic()
        if remaining <= 0:
            return
        time.sleep(min(_INTERRUPTIBLE_SLICE, remaining))


def mock_generate_task(payload: dict[str, Any]) -> dict[str, Any]:
    """内置模拟「接口描述生成」任务。

    根据 payload 中的 ``sleep`` / ``jitter`` / ``fail_rate`` 模拟耗时与随机失败，
    返回一份确定性的接口描述结构。等待过程可被长任务看门狗实时中断。
    """
    sleep_s = float(payload.get("sleep", 0.05))
    jitter = float(payload.get("jitter", 0.0))
    if jitter > 0:
        sleep_s += random.random() * jitter
    if sleep_s > 0:
        interruptible_sleep(sleep_s)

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


@dataclass
class _Attempt:
    """一项已领取、正在执行的尝试（长任务模式的心跳/看门狗登记项）。"""

    request_id: str
    lease_token: str
    thread: threading.Thread
    started_mono: float
    deadline_mono: float
    slot_released: bool = False
    canceled: bool = False
    cancel_at: Optional[float] = None  # 注入超时的时刻，用于卡死线程的兜底回收


class Worker:
    """固定并行度的工作循环；可在多线程或多进程中各自实例化。

    长任务模式（``long_task=True``，仅可显式开启）
    -----------------------------------------------

    适用于生成耗时可能超过初始租期的任务：

    * 后台心跳线程每个 ``renew_interval`` 用**单条写事务**批量续租本
      Worker 全部在途租约，因此续租事务数只与心跳次数有关，不随在途
      任务数线性增长；
    * 任务在配置上限 ``max_task_seconds`` 内完成的，租约始终有效，仍由
      首次尝试确认（不会因初始租期到期而换手）；
    * 超过上限的任务会被实际中断（向任务线程注入 :class:`TaskTimeout`），
      其租约经令牌校验后立即失效、执行位腾出，同一 Worker 可继续领取
      其它任务；原请求留在队列原位、命名空间占位不变，可被立即重新领取；
    * 进程被强杀后心跳随之消失，旧租约最迟一个租期到期即可被重新领取；
      换手后旧尝试的续租、确认与释放都会因令牌不符而失败。
    """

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
        long_task: bool = False,
        max_task_seconds: Optional[float] = None,
        renew_interval: Optional[float] = None,
    ):
        if concurrency < 1:
            raise ValueError("concurrency 必须 >= 1")
        # 长任务参数校验：模式必须显式开启，且开启后必须配置时长上限。
        if not long_task:
            if max_task_seconds is not None or renew_interval is not None:
                raise ValueError(
                    "max_task_seconds / renew_interval 仅在 long_task=True 时可用"
                )
        else:
            if max_task_seconds is None or float(max_task_seconds) <= 0:
                raise ValueError("长任务模式必须配置正数 max_task_seconds")
            if renew_interval is None:
                renew_interval = float(lease_seconds) / 2.0
            if not (0 < float(renew_interval) <= float(lease_seconds)):
                raise ValueError(
                    "renew_interval 必须满足 0 < renew_interval <= lease_seconds"
                )
        self.db_path = db_path
        self.concurrency = concurrency
        self.lease_seconds = lease_seconds
        self.poll_interval = poll_interval
        self.owner = owner or f"pid-{os.getpid()}"
        self.task_fn = task_fn
        self.idle_timeout = idle_timeout
        self.max_tasks = max_tasks
        self.long_task = long_task
        self.max_task_seconds = (
            float(max_task_seconds) if max_task_seconds is not None else None
        )
        self.renew_interval = (
            float(renew_interval) if renew_interval is not None else None
        )
        self._stop = threading.Event()
        self._slots = threading.BoundedSemaphore(concurrency)
        # 在途尝试登记表（仅长任务模式使用），由心跳线程与主循环共同访问。
        self._attempts: list[_Attempt] = []
        self._attempts_lock = threading.Lock()
        self.claimed = 0
        self.completed = 0  # 只统计真正确认的请求（换手重试不重复计数）
        self.confirmed = 0
        self.failed = 0
        self.timed_out = 0  # 达到时长上限被中断的任务数

    def stop(self, *_args: Any) -> None:
        self._stop.set()

    def run(self) -> dict[str, int]:
        queue = Queue(self.db_path)
        if threading.current_thread() is threading.main_thread():
            signal.signal(signal.SIGTERM, self.stop)
            signal.signal(signal.SIGINT, self.stop)
        heartbeat: Optional[threading.Thread] = None
        if self.long_task:
            heartbeat = threading.Thread(
                target=self._heartbeat_loop, args=(queue,), daemon=True
            )
            heartbeat.start()
        threads: list[threading.Thread] = []
        # 仅当队列中已无未完成请求时才视为空闲；等待租约到期不算空闲。
        idle_since: Optional[float] = None
        try:
            while not self._stop.is_set():
                if self.max_tasks is not None and self.completed >= self.max_tasks:
                    break
                if not self._slots.acquire(timeout=self.poll_interval):
                    continue  # 没有空闲执行位：不领取任何请求
                if self._stop.is_set():
                    # 等待执行位期间收到停止信号：归还并退出，不再领取新任务。
                    self._slots.release()
                    break
                if self.long_task:
                    # 主循环也即时检查一次超时/换手，不把看门狗职责完全
                    # 留给心跳：短生命周期（如达到 max_tasks 即退出）的
                    # Worker 可能等不到下一个心跳周期。
                    self._check_attempts(queue)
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
                now_mono = time.monotonic()
                attempt: Optional[_Attempt] = None
                if self.long_task:
                    attempt = _Attempt(
                        request_id=claim.request_id,
                        lease_token=claim.lease_token,
                        thread=t,
                        started_mono=now_mono,
                        deadline_mono=now_mono + self.max_task_seconds,
                    )
                    with self._attempts_lock:
                        self._attempts.append(attempt)
                t.start()
                threads.append(t)
                threads = [x for x in threads if x.is_alive()]
        finally:
            # 先停心跳，避免它在收尾阶段继续注入超时或续租。
            self._stop.set()
            if heartbeat is not None:
                heartbeat.join(timeout=self.poll_interval * 4 + 1.0)
            if self.long_task:
                # 关闭阶段对仍在执行的尝试统一中断并兜底腾位，保证 run()
                # 不会因某个卡死任务而长时间等待；令牌保护使租约/占位不被
                # 误改（已换手的尝试 release_lease 不会命中）。
                with self._attempts_lock:
                    remaining = list(self._attempts)
                for a in remaining:
                    self._cancel_attempt(a, queue, handover=False)
                # 给可中断任务一点时间响应注入的异常。
                deadline = time.monotonic() + max(self.poll_interval * 4, 0.2)
                for a in remaining:
                    left = max(0.0, deadline - time.monotonic())
                    a.thread.join(timeout=left)
                    if a.thread.is_alive():
                        # 线程卡在不可中断的代码里：执行位仍要腾出，进程
                        # 退出后守护线程随之消亡，租约到期后由其它 Worker 接手。
                        self._release_slot(a.request_id)
            else:
                for t in threads:
                    t.join()
            queue.close()
        return {
            "claimed": self.claimed,
            "completed": self.completed,
            "confirmed": self.confirmed,
            "failed": self.failed,
            "timed_out": self.timed_out,
            "renew_tx": queue.renew_tx_count,
            "renewed_rows": queue.renewed_row_count,
        }

    def _run_one(self, queue: Queue, claim: Claim) -> None:
        task_error: Optional[str] = None
        result = None
        try:
            result = self.task_fn(claim.payload)
        except TaskTimeout:
            # 看门狗触发的硬超时：租约已由 _cancel_attempt 令牌保护地置为
            # 过期（占位不动），这里只负责统计与腾出执行位，本尝试不写结果。
            self.timed_out += 1
            self._release_slot(claim.request_id)
            with self._attempts_lock:
                self._attempts = [
                    a for a in self._attempts
                    if a.request_id != claim.request_id
                ]
            return
        except Exception as exc:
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
            self._release_slot(claim.request_id)
            with self._attempts_lock:
                self._attempts = [
                    a for a in self._attempts
                    if a.request_id != claim.request_id
                ]

    def _release_slot(self, request_id: str) -> None:
        """执行位只释放一次（正常结束与卡死兜底共用同一守卫）。"""
        with self._attempts_lock:
            target = next(
                (a for a in self._attempts if a.request_id == request_id), None
            )
            if target is not None and target.slot_released:
                return
            if target is not None:
                target.slot_released = True
        self._slots.release()

    # ------------------------------------------------- 长任务心跳与超时看门狗
    def _heartbeat_loop(self, queue: Queue) -> None:
        """每个周期：单事务批量续租全部在途租约；处理超时与换手失效。

        续租写事务数 == 心跳周期数，与同一 Worker 的在途任务数无关。
        """
        while not self._stop.wait(self.renew_interval):
            with self._attempts_lock:
                snapshot = list(self._attempts)
            if not snapshot:
                continue
            renewals = [
                (a.request_id, a.lease_token)
                for a in snapshot
                if not a.canceled
            ]
            # 单条写事务批量续租；令牌已失效（换手/确认）的行被跳过。
            renewed = set(queue.renew_leases(renewals, self.lease_seconds))
            self._check_attempts(queue, renewed)

    def _check_attempts(
        self, queue: Queue, renewed: Optional[set[str]] = None
    ) -> None:
        """检查在途尝试的超时与（可选的）换手失效，必要时中断并腾位。

        ``renewed`` 为本次心跳实际续租成功的 request_id 集合；为 None 时
        （主循环即时检查）只处理达到时长上限的超时，换手仍由心跳负责。
        所有取消动作经同一守卫，重复触发是幂等的。
        """
        now_mono = time.monotonic()
        grace = max(self.renew_interval * 2.0, 0.1)
        with self._attempts_lock:
            snapshot = list(self._attempts)
        for a in snapshot:
            if a.canceled:
                # 已注入超时但线程迟迟不退出（卡在不可中断的代码里）：
                # 兜底腾出执行位，让同一 Worker 的其它任务继续领取。
                if (
                    a.cancel_at is not None
                    and now_mono - a.cancel_at >= grace
                    and not a.slot_released
                ):
                    self._release_slot(a.request_id)
                continue
            if renewed is not None and a.request_id not in renewed:
                # 续租未命中：租约已被其它持有者接手或已确认。
                # 立刻中断本尝试的执行，旧尝试不得再产生结果或占住执行位。
                self._cancel_attempt(a, queue, handover=True)
            elif now_mono >= a.deadline_mono:
                # 超过配置的任务时长上限：实际停掉执行并腾出执行位。
                self._cancel_attempt(a, queue, handover=False)

    def _cancel_attempt(
        self, attempt: _Attempt, queue: Queue, *, handover: bool
    ) -> None:
        with self._attempts_lock:
            if attempt.canceled:
                return
            attempt.canceled = True
            attempt.cancel_at = time.monotonic()
        if not handover:
            # 超时：主动让租约立即失效（令牌保护，占位保持不变）。
            queue.release_lease(attempt.request_id, attempt.lease_token)
        # 向任务线程注入异常，中断 time.sleep 等可中断等待，实际停掉执行。
        rc = ctypes.pythonapi.PyThreadState_SetAsyncExc(
            ctypes.c_long(attempt.thread.ident),
            ctypes.py_object(TaskTimeout),
        )
        if rc == 0:
            # 线程已结束：直接兜底腾位（正常路径通常已释放，守卫保证幂等）。
            self._release_slot(attempt.request_id)
        elif rc > 1:
            # 按文档要求撤销异常状态，交给下一周期重试。
            ctypes.pythonapi.PyThreadState_SetAsyncExc(
                ctypes.c_long(attempt.thread.ident), None
            )


# --------------------------------------------------------------------- 多进程
def _worker_entry(
    db_path: str,
    concurrency: int,
    lease_seconds: float,
    poll_interval: float,
    idle_timeout: Optional[float],
    max_tasks: Optional[int],
    owner: str,
    long_task: bool,
    max_task_seconds: Optional[float],
    renew_interval: Optional[float],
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
        long_task=long_task,
        max_task_seconds=max_task_seconds,
        renew_interval=renew_interval,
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
    long_task: bool = False,
    max_task_seconds: Optional[float] = None,
    renew_interval: Optional[float] = None,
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
            long_task,
            max_task_seconds,
            renew_interval,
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
    w.add_argument("--long-task", action="store_true",
                   help="开启长任务模式：心跳批量续租，任务可超过初始租期")
    w.add_argument("--max-task-seconds", type=float, default=None,
                   help="长任务模式下单项任务的时长上限，超时即中断并腾位")
    w.add_argument("--renew-interval", type=float, default=None,
                   help="长任务模式的续租心跳间隔（秒），默认租期的一半")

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
                long_task=args.long_task,
                max_task_seconds=args.max_task_seconds,
                renew_interval=args.renew_interval,
            )
            summary = w.run()
            print(json.dumps(summary, ensure_ascii=False))
            return 0
    finally:
        queue.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
