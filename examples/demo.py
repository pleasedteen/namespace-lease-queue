#!/usr/bin/env python3
"""nsqueue 端到端演示（只读/临时库，不影响任何现有数据）。

流程：
  1. 在临时目录创建 SQLite 队列并配置命名空间容量；
  2. 构建端提交若干跨命名空间的接口描述生成请求，含一个满载可重试案例；
  3. 启动 2 个独立工作进程（各自并行度 2）处理就绪请求；
  4. 构建端轮询查询，只把 confirmed 的结果作为准。

运行：
    python3 examples/demo.py
"""

import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from nsqueue.queue import Queue  # noqa: E402


def main() -> int:
    workdir = tempfile.mkdtemp(prefix="nsqueue-demo-")
    db_path = os.path.join(workdir, "queue.db")
    print(f"数据库文件: {db_path}")
    queue = Queue(db_path)

    # 1) 命名空间容量配置。
    queue.set_namespace_cap("billing", 2)
    queue.set_namespace_cap("users", 10)
    queue.set_namespace_cap("catalog", 10)

    # 2) 提交请求。
    submissions = [
        (["billing", "users"], {"name": "CreateInvoice", "sleep": 0.3}),
        (["billing"], {"name": "ListBills", "sleep": 0.3}),
        (["catalog"], {"name": "ListCatalog", "sleep": 0.3}),
    ]
    request_ids = []
    for nss, payload in submissions:
        res = queue.submit(nss, payload)
        print(f"提交 {payload['name']:>12} 命名空间={nss} -> "
              f"accepted={res.accepted} id={res.request_id}")
        request_ids.append(res.request_id)

    # 容量上限：billing 已有 2 个未完成占位，再提必被可重试拒绝。
    full = queue.submit(["billing"], {"name": "OverCap"})
    print(f"满载提交 OverCap -> accepted={full.accepted} "
          f"retryable={full.retryable} 满载命名空间={full.full_namespaces}")
    queue.close()

    # 3) 启动 2 个独立工作进程，每个进程并行度 2（共 4 个执行位）。
    procs = []
    for i in range(2):
        log = open(os.path.join(workdir, f"worker-{i}.log"), "w")
        p = subprocess.Popen(
            [sys.executable, "-m", "nsqueue", "worker",
             "--db", db_path, "-j", "2",
             "--lease-seconds", "10", "--idle-timeout", "3"],
            cwd=str(ROOT), stdout=log, stderr=subprocess.STDOUT,
        )
        procs.append((p, log))
        print(f"启动工作进程 pid={p.pid} 并行度=2")

    # 4) 构建端轮询：只认 confirmed 结果。
    queue = Queue(db_path)
    deadline = time.time() + 20
    while time.time() < deadline:
        infos = [queue.get(rid) for rid in request_ids]
        if all(i and i["confirmed"] for i in infos):
            break
        time.sleep(0.1)
    for p, log in procs:
        p.wait(timeout=15)
        log.close()

    print("\n确认结果（构建端以队列确认结果为准）:")
    for rid, (nss, payload) in zip(request_ids, submissions):
        info = queue.get(rid)
        result = info["result"] or {}
        print(f"  - {payload['name']:>12} confirmed={info['confirmed']} "
              f"attempts={info['attempts']} "
              f"完成者={info['completed_by']} "
              f"描述={result.get('description')}")

    print("\n工作进程统计:")
    for i in range(2):
        with open(os.path.join(workdir, f"worker-{i}.log")) as f:
            print(f"  worker-{i}: {f.read().strip()}")
    print("\n队列统计:")
    print(json.dumps(queue.stats(), ensure_ascii=False, indent=2))
    queue.close()

    shutil.rmtree(workdir, ignore_errors=True)
    print(f"\n演示完成，临时目录已清理: {workdir}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
