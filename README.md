# nsqueue —— 本地持久化命名空间队列

用 Python 标准库 + SQLite 实现的本地持久化队列，供构建端提交「接口描述生成」
请求并查询确认结果。零第三方依赖，单文件数据库即可运行。

## 它保证什么

1. **命名空间串行、无关请求并行**：每项请求声明涉及的全部命名空间；共享任一
   命名空间的请求严格按入队顺序处理——即使前项还在等待另一个命名空间，后项也
   必须等它完成。互不相关的就绪请求可被多个工作进程并行领取。
2. **可配置并行度、按需领取**：每个工作进程的并行度（执行位数量）可配置，只有
   存在空闲执行位时才去领取一个可立即执行的请求。
3. **租约与换手**：领取即获得带到期时间的租约令牌。租约到期后，未完成的请求可
   按原入队顺序被重新领取；只有持有当前有效租约的尝试才能确认结果，旧令牌的提交
   会被拒绝。
4. **确认后才释放占位**：结果确认与「删除该请求在全部命名空间中的占位」在同一
   事务内完成。构建端只把 `confirmed=true` 的结果作为准。
5. **命名空间容量**：每个命名空间可配置未完成请求上限；任一相关命名空间满载时，
   整项提交返回 `retryable=true` 的满载结果，不写入任何数据，调用方可稍后重试。
6. **强制重启可恢复**：所有状态都在 SQLite（WAL 模式）中。进程被 SIGKILL 后，
   已确认结果仍可查询；未完成请求保留原顺序与全部占位，待旧租约到期后续跑。
7. **热点积压不影响无关领取**：领取时只扫描命名空间表，经 `(namespace, seq)`
   索引取每个命名空间的队头。候选请求检查数上界 = 命名空间数量，与单个命名空间
   内的积压长度无关。实测积压 100 → 10000 条，无关请求领取耗时均约 0.05ms。
8. **长任务模式（可选，命令行 `--long-task` 开启）**：生成耗时可能超过初始
   租期时，后台心跳用**单条写事务**批量续租同一 Worker 的全部在途租约——
   续租事务数只取决于心跳次数，不随在途任务数线性增长。只要任务在配置上限
   `--max-task-seconds` 内完成，租约始终有效，仍由首次尝试确认。
   - 超过上限的任务会被**实际中断**（向任务线程注入 `TaskTimeout`）并立即
     腾出执行位，同一 Worker 可继续领取其它任务；原请求留在队列原位、命名
     空间占位不变，租约立即失效，可被马上重新领取。
   - 强杀仍有在途任务的 Worker 后，心跳随进程消失，原请求**最迟一个租期**
     即可被重新领取；换手后旧尝试的续租、确认、释放全部因令牌不符而失败。
   - 任务内部的等待需使用 `nsqueue.interruptible_sleep`（内置模拟任务已采用），
     才能被超时实时中断；卡在不可中断 C 调用里的任务由看门狗兜底腾出执行位，
     其租约到期后再由其它 Worker 接手。

## 目录结构

```
nsqueue/
  __init__.py      公共 API
  queue.py         表结构、提交/领取/确认/查询/容量规则
  worker.py        工作进程与内置模拟生成任务（含命令行入口）
  __main__.py      python -m nsqueue 入口
examples/
  demo.py          端到端演示（多进程 worker + 满载重试 + 结果查询）
tests/
  run_tests.py     本地测试套件（一条命令，80 秒内，中文可读输出）
```

## 启动说明

环境要求：Python ≥ 3.9（开发验证于 3.11），仅用标准库，无需 `pip install`。

### 方式一：作为库使用

```python
from nsqueue import Queue

queue = Queue("/path/to/queue.db")
queue.set_namespace_cap("billing", 100)   # 配置未完成上限

# 构建端提交（可声明多个命名空间）
res = queue.submit(["billing", "users"], {"name": "CreateInvoice"})
if not res.accepted:
    assert res.retryable                  # 满载，可重试
    ...
request_id = res.request_id

# 工作端：固定并行度，只有空闲执行位才领取
from nsqueue.worker import Worker
worker = Worker("/path/to/queue.db", concurrency=4, lease_seconds=30)
worker.run()        # 循环领取→执行模拟任务→确认；可设 max_tasks / idle_timeout

# 长任务模式：任务可能超过初始租期时显式开启，并给出时长上限
from nsqueue import interruptible_sleep

def my_generator(payload):
    interruptible_sleep(payload.get("sleep", 1))  # 可被超时实时中断的等待
    return {"description": "..."}

long_worker = Worker(
    "/path/to/queue.db", concurrency=4, lease_seconds=30,
    long_task=True, max_task_seconds=600, renew_interval=15,
    task_fn=my_generator,
)
long_worker.run()

# 构建端查询：只认 confirmed
info = queue.wait_for(request_id, timeout=30)
if info and info["confirmed"]:
    result = info["result"]
```

### 方式二：命令行（可起多个独立进程）

```bash
DB=/tmp/nsqueue/q.db

# 配置命名空间容量
python3 -m nsqueue set-cap --db $DB billing 100

# 构建端提交（-n 可重复传入，表示涉及的多个命名空间）
python3 -m nsqueue submit --db $DB -n billing -n users \
    --payload '{"name":"CreateInvoice","sleep":0.2}'

# 工作进程：每个进程并行度 2；想开几个进程就启动几条命令
python3 -m nsqueue worker --db $DB -j 2 --lease-seconds 30 --idle-timeout 5

# 长任务模式（生成可能超过初始租期时）：
#   --long-task            开启心跳批量续租
#   --max-task-seconds     单项任务时长上限，超时即中断并腾出执行位（必填）
#   --renew-interval       续租心跳间隔，默认租期的一半
python3 -m nsqueue worker --db $DB -j 2 --lease-seconds 30 \
    --long-task --max-task-seconds 600 --renew-interval 10 --idle-timeout 5

# 构建端查询结果
python3 -m nsqueue get --db $DB <request_id>

# 队列统计
python3 -m nsqueue stats --db $DB
```

### 端到端演示

```bash
python3 examples/demo.py
```

会在临时目录建库、提交请求（含一个满载可重试案例）、启动 2 个并行度为 2 的
工作进程，并打印确认结果与统计，结束后自动清理。

## 内置模拟生成任务

`nsqueue.worker.mock_generate_task(payload)` 是开箱即用的模拟任务，支持：

| payload 字段 | 含义 |
| --- | --- |
| `name` | 接口名，出现在生成的描述中 |
| `sleep` | 模拟处理耗时（秒），默认 0.05 |
| `jitter` | 在 `sleep` 基础上叠加的随机抖动上限 |
| `fail_rate` | 抛错概率（0~1），用于演练失败确认与占位释放 |

返回一份确定性的接口描述结构（operations、命名空间、生成时间、worker pid）。
其等待过程经 `interruptible_sleep` 实现，可被长任务看门狗实时中断。
需要接入真实生成器时，向 `Worker(..., task_fn=你的函数)` 传入同签名函数；
若希望超时能立即停掉执行，函数内部的等待/轮询请改用
`nsqueue.interruptible_sleep`（普通 `time.sleep` 长阻塞要等其自然结束才会
响应注入的超时异常）。

## 本地测试

一条命令：

```bash
python3 tests/run_tests.py
```

约 12 秒跑完（预算 80 秒），输出每组的中文检查项与总耗时，失败时退出码非 0。
覆盖：

1. **并行领取**：2 进程 × 并行度 2 处理 4 个无关请求（墙钟时间证明并行），
   并验证共享命名空间严格 FIFO、无关请求不被前项阻塞；
2. **租约换手**：未到期不可抢、到期后按原顺序重领、attempts 累加、旧令牌确认
   被拒、新持有者确认后才释放占位；
3. **强制重启**：SIGKILL 杀死在途 worker，新进程打开同一库后已提交记录与占位
   完整、旧租约到期后续跑、跨命名空间屏障与 FIFO 顺序保持；
4. **热点积压**：同一命名空间积压 100 与 10000 条两种库，验证队头查询走索引、
   候选检查数恒等于命名空间数、领取耗时与积压长度无关，并完整 FIFO 排空；
5. **容量上限**：满载返回可重试结果且不留数据、跨命名空间整项拒绝、占位释放后
   可重新提交；
6. **长任务首次确认（多进程）**：任务时长超过初始租期，但在配置上限内完成，
   经心跳续租后仍由首次尝试确认，attempts 不增加；
7. **长任务超时（多进程）**：超过上限的任务被实际中断、腾出执行位使同 Worker
   的无关任务继续推进；原请求留原位、占位不释放、租约立即失效可被重领，旧/伪造
   令牌确认被拒，只有合法确认才释放占位；
8. **强杀接管（多进程）**：SIGKILL 杀死有在途长任务的 Worker，原请求最迟一个
   租期被重新领取，旧尝试的确认与释放均被令牌校验拒绝，占位全程保留；
9. **续租扩展性（多进程 CLI）**：相同租期与观察时长下，1 个与 8 个在途任务的
   续租写事务数相同（实测均为 6 个事务），而续租行数随任务数增长（6 → 48）。

## 数据模型与关键机制

```
requests(id, seq 全局入队序, payload, status[pending|leased|done],
         lease_until, lease_token, attempts, result, error, ...)
req_ns(namespace, seq, request_id)     -- 每个请求在其各命名空间占一个位
namespaces(name, max_pending)          -- 容量配置
```

- **就绪判定**：请求在它涉及的*每一个*命名空间都是队头（`req_ns` 中该
  namespace 的最小 seq），且无有效租约。
- **领取**：单条 `BEGIN IMMEDIATE` 事务内，按命名空间索引取各队头 → 取并集 →
  按 seq 顺序选出第一个全部队头且租约空闲的请求 → 写入新租约。多进程竞争失败时
  整轮重试。
- **确认**：同一事务内校验租约令牌与到期时间、写 `done` 结果、删除全部
  `req_ns` 占位；任一步不满足则返回 `invalid_lease`，占位保持不变。
- **续租（长任务模式）**：心跳线程把本 Worker 全部在途租约的
  `(request_id, lease_token)` 收集后，在**单条 `BEGIN IMMEDIATE` 事务**内逐条
  条件更新 `lease_until`（仅当令牌仍匹配且未确认）。因此每个心跳周期固定 1 个
  写事务，与在途任务数无关；进程内 `renew_tx_count` / `renewed_row_count`
  两个诊断计数分别记录事务数与实际续租行数。
- **超时（长任务模式）**：任务超过 `max_task_seconds` 时，看门狗经
  `PyThreadState_SetAsyncExc` 向任务线程注入 `TaskTimeout` 实际中断执行，并
  令牌保护地把 `lease_until` 置为当前时刻（请求、seq、占位均不动），随后腾出
  执行位。线程若卡在不可中断的 C 调用中，看门狗在一个宽限期后兜底腾位。
- **换手安全性**：续租、主动释放、确认三类写操作都带 `lease_token` 条件；
  一旦请求被其它尝试领取（令牌更换），旧尝试的所有写操作命中 0 行而失效。
- **持久化**：WAL 日志 + `synchronous=NORMAL`，写提交即落盘；强制杀进程不会丢失
  已确认数据。
