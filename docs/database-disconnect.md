# PostgreSQL 断连与结果恢复

RunProof 在专用 PostgreSQL 18.6 实例上验证了数据库不可用、后端无响应、在途连接被终止、提交前断连及提交完成后的确认中断。任务领取和结果接收仍以 PostgreSQL 状态为准。

## 行为

| 发生阶段 | 实际行为 |
| --- | --- |
| 领取前数据库不可用 | Worker 报错退出。数据库恢复后再次查询，原 Job 保持排队，Attempt 数仍为零。 |
| 执行中数据库不回包或关闭连接 | Worker 每约一秒检查取消状态，单个数据库操作最多等待三秒。失去确认后停止本地 adapter。任务是否可重新执行按原租约和回收规则决定。 |
| 结果已生成、提交前断连 | 私有目录保留结果、身份和摘要。数据库恢复后，原 Job、Attempt、令牌和租约仍有效时才接收同一结果。 |
| 提交已生效、Worker 未得到成功结论 | 恢复查询已有结果并比对摘要，报告 `ALREADY_ACCEPTED`。结果和接收事件各保留一条。 |
| 找到待提交结果时原租约已过期 | 结果写入旧 Attempt 的迟到证据。可安全重跑的 fixture 在确认旧进程已退出后取得新令牌。 |
| RAG 请求已发出、远端结果未知 | 本地进程退出后，Job 在过期并核对时保持待核对。验收替身的请求计数始终为一。 |

Worker 在写清理状态和提交终态前，将已返回的结果原子写入本地文件。文件记录绑定实验、Job、Attempt、fencing token 和 SHA-256。写入方持有文件锁，其他 Worker 跳过正在提交的结果。恢复只有在数据库确认正式接收、结果已存在或迟到证据已保存后才清理文件。摘要或身份冲突时保留文件供核对。

默认目录为当前工作目录下的 `runtime/pending-results`。可用 `RUNPROOF_PENDING_DIR` 明确指定同一台主机上的私有持久目录，执行和核对进程应使用相同目录。待提交结果可能含原始 RAG 响应，请用同一系统用户访问。PostgreSQL 与本地文件在不同主机或磁盘遗失的情况需要独立设计。

## 验收边界

后端暂停的受控试验中，fixture Worker 约四秒退出，子进程已消失。数据库恢复、确认回收并在测试库注入租约过期后，第二次 Attempt 提交唯一结果。数据库会话终止的 RAG 对照使用本机可计数的 HTTP 替身，远端效果是否发生保持待核对。

提交后的试验是在真实事务已经提交后终止该 Worker 的 PostgreSQL 会话，在 Worker 收到应用层成功返回之前注入错误。此处验证结果已存在时的恢复路径，未测量网络层提交响应丢失的概率。整个实验没有调用模型服务。

## 复现与恢复

对已经获准连接的专用 PostgreSQL 测试数据库，运行以下命令。暂停后端试验仅在本机 Linux 上、显式指定专用 postmaster PID 并通过进程身份核对时执行。该测试会向唯一标记的本机测试后端发送暂停和恢复信号。

```bash
export RUNPROOF_TEST_DATABASE_URL='host=/path/to/private/socket port=55439 dbname=runproof_test'
export RUNPROOF_LOCAL_POSTGRES_PID=$(head -n 1 /path/to/data/postmaster.pid)
.venv/bin/python -B -m unittest discover -s tests -p test_db_disconnect.py -v
```

恢复数据库后，使用原实验 ID 查询状态，再用 `reconcile` 对待提交文件与数据库状态做核对。两者均使用原运行使用的 `RUNPROOF_PENDING_DIR`。还在排队或符合 fixture 恢复条件的任务，可由常规 Worker 继续领取。

```bash
.venv/bin/python -m runproof status "$experiment_id"
.venv/bin/python -m runproof reconcile "$experiment_id"
```

[断连测试](../tests/test_db_disconnect.py) · [本地检查点](../runproof/pending.py) · [数据库提交](../runproof/store.py)

## 远端结果待核对

校园 RAG 已收到请求时，本地超时可能保存为 `TIMED_OUT`，同时带有 `remote_outcome_unknown=true`。Worker 失联后租约到期则可能把 Job 留在 `NEEDS_RECONCILIATION`。两种情况都能在 `reconcile` 的 `needs_reconciliation` 中看到。以下操作使用原运行的数据库、`RUNPROOF_PENDING_DIR` 和同一系统用户。

1. 保存 `status` 和 `trace`。以 Experiment ID、Job ID、Task ID、Attempt ID 和时间窗为索引，记录执行状态、错误码和最后事件。
2. 运行 `reconcile`，再保存一次 `status`。检查 `local_cleanup` 和 `pending_results`，记录本地进程、容器和待提交结果的处理情况。`WORKER_CONFIRMED` 表示 Worker 已确认本地清理。远端请求仍按服务侧证据核对。
3. 优先用服务或供应商请求 ID 查询远端记录。校园 RAG 基础适配器发送问题，匹配历史时还要结合服务实例、时间窗和可用的调用账本。存在重复问题或多条候选记录时，保留待核对，并在运维记录中注明证据缺口。

| 服务侧证据 | 运维决定 |
| --- | --- |
| 能唯一确认已处理 | 记录远端结果或历史条目、用量与费用线索，保留原 Attempt 的记录。 |
| 能确认未执行 | 记录核对依据。若操作者明确决定执行一次新实验，使用常规创建与启动流程，在运维记录中关联新旧 Experiment ID 和各自的用量。 |
| 服务端能按原操作键安全重放 | 核对服务的幂等契约和调用入口传递原键的能力，按服务确认的流程处理。校园 RAG 的通用入口传递 question 字段，此类操作键须由服务端提供其他受支持的入口。 |
| 记录缺失、查不到唯一请求，或效果仍未知 | 保持待核对，保存已查来源和剩余问题。 |

`reconcile` 处理本地证据。人工判断和远端查询结论另存运维记录，`v0.1.0` 的 `rerun --allow-external` 仍会拦截含有远端结果未知任务的父实验。 [回看与重跑](execution-history.md)

### 产物保留与清理

- **待提交检查点**放在 `RUNPROOF_PENDING_DIR` 下。由 `reconcile` 核对 Experiment、Job、Attempt、令牌和结果摘要。返回 `RECOVERED_AND_ACCEPTED`、`ALREADY_ACCEPTED` 或 `LATE_RESULT_RECORDED` 时，数据库已有对应证据，命令会清理检查点。正在写入、等待租约到期、身份或摘要冲突的文件保留。
- **RepoFix Attempt 目录**放在 `RUNPROOF_REPOFIX_ARTIFACT_ROOT` 下。数据库结果绑定 `patch.diff` 和 `run.json` 的摘要，独立评分与 Coding 报告依赖这些文件。也要保留旧 Attempt、迟到结果或未结事件所需的产物。容器回收由 Attempt 标签限定，文件清理单独核对。 [RepoFix 产物协议](repofix-adapter.md#执行独立评分与回收)
- **疑似孤儿目录**先确认同一 Attempt 无活动进程、容器或在途提交，并核对当前、历史及迟到记录。保留目录清单、摘要和核对结论。满足既有保留要求后，才把已确认可清理的目录纳入人工清理范围。通用文件整理采用这个人工流程。

### 按 Attempt 对账

运维记录沿用 Experiment、Job 和 Attempt ID。对每条确认关联的供应商请求，记录服务、模型、请求 ID、派发时间、请求类型、已报告 token、实际金额和币种、证据来源。一次 Attempt 可能对应多条嵌入和生成请求。按供应商、工作空间与请求 ID 去重，并单列导入语料等实验级开销。重跑产生的新请求归其新 Attempt。

`trace` 中的 `recorded_usage` 来自已保存结果。缺失用量或账单金额记为 `null`，另列已知小计和待核实条目。真实开发与封存评测的账本可核对请求数和返回 token，实际账单金额继续依据供应商账单确认。 [RAG 评测与请求口径](rag-evaluation.md)

### 本机演练

从仓库根目录运行。设置 `RUNPROOF_TEST_DATABASE_URL` 指向专用 PostgreSQL 测试库，使用仓库依赖。以下命令启动已有的回环 HTTP 替身，把所有记录留在一个私有目录。

```bash
(
  set -eu
  umask 077
  export RUNPROOF_DATABASE_URL="$RUNPROOF_TEST_DATABASE_URL"
  mkdir -p runtime
  drill=$(mktemp -d "$PWD/runtime/operations.XXXXXXXX")
  export RUNPROOF_PENDING_DIR="$drill/pending"

  .venv/bin/python -m runproof.fault_matrix --output "$drill/scenarios" \
    --case http-timeout --case side-effect-queryable \
    --case side-effect-unqueryable --case crash-before-commit

  experiment_id=$(.venv/bin/python - "$drill/scenarios/trials.jsonl" <<'PY'
import json
import sys

with open(sys.argv[1], encoding="utf-8") as trials:
    print(next(row["experiment_id"] for row in map(json.loads, trials) if row["case"] == "http-timeout"))
PY
  )
  .venv/bin/python -m runproof status "$experiment_id" > "$drill/status-before.json"
  .venv/bin/python -m runproof trace "$experiment_id" --task http-timeout > "$drill/trace.json"
  .venv/bin/python -m runproof reconcile "$experiment_id" > "$drill/reconcile.json"
  .venv/bin/python -m runproof status "$experiment_id" > "$drill/status-after.json"
  .venv/bin/python -m runproof report "$experiment_id" --format html > "$drill/report.html"
  cmp "$drill/status-before.json" "$drill/status-after.json"

  rerun_exit=0
  .venv/bin/python -m runproof rerun "$experiment_id" --allow-external \
    > "$drill/rerun.stdout" 2> "$drill/rerun.stderr" || rerun_exit=$?
  test "$rerun_exit" -eq 2
  grep -q 'finish or reconcile the parent experiment' "$drill/rerun.stderr"
  printf '%s\n' "$drill"
)
```

核对 `scenarios/summary.json` 的四项检查。超时对照中替身收到一次 POST，唯一 Attempt 保存 `DEADLINE_EXCEEDED`，`reconcile` 继续列出该 Attempt，前后 Job 状态一致。重跑命令拒绝入队。演练使用回环服务，外部模型调用为零，产品记录中的远端用量和费用仍是 `null`。

可查询副作用替身能查到唯一已写入记录，并验证同键操作的效果保持一条。查询不可用的对照保留原请求的待核对状态。提交前崩溃对照验证旧文件仍可按 Attempt 和摘要核对，新 Attempt 提交唯一结果。该文件由故障脚本注入，生产检查点的清理由断连回归覆盖。
