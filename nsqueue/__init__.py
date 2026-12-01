"""nsqueue —— 基于 SQLite 的本地持久化命名空间队列。

用于构建端提交「接口描述生成」请求并轮询确认结果：

* 每项请求声明它涉及的全部命名空间；
* 共享任一命名空间的请求严格按入队顺序串行处理；
* 互不相关的就绪请求可由多个工作进程并行领取；
* 租约到期后未完成的请求可按原顺序被重新领取；
* 只有持有有效租约的尝试能确认结果，确认后才释放全部命名空间占位；
* 每个命名空间有可配置的未完成请求上限，满载时整项提交返回可重试错误；
* 所有状态都在 SQLite 中，强制停止重启后已确认结果仍可查询。
"""

from .queue import (
    Claim,
    CompleteResult,
    Queue,
    QueueError,
    RetryableFull,
    SubmitResult,
)
from .worker import TaskTimeout, Worker, interruptible_sleep, mock_generate_task

__all__ = [
    "Queue",
    "SubmitResult",
    "Claim",
    "CompleteResult",
    "QueueError",
    "RetryableFull",
    "Worker",
    "TaskTimeout",
    "interruptible_sleep",
    "mock_generate_task",
]
