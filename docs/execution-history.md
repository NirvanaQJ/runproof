# 轨迹回看、fixture 回放与真实重跑

三种操作使用同一套冻结清单、Job 和 Attempt 标识。状态、质量和评分错误继续分别记录。

| 操作 | 读取／写入 | 执行与费用 |
| --- | --- | --- |
| `trace` | 在 PostgreSQL 只读事务中查看原 Job、Attempt、已持久化事件、结果与评分 | 只读已有记录，0 个新模型或工具调用 |
| `replay-fixture` | 读取原 fixture 的事件和已保存的输出，核对令牌、旧结果拒绝、唯一终态和结果摘要 | 在内存推演状态，0 个新模型或工具调用、0 个新 Attempt |
| `rerun` | 创建新 Experiment 和新 Job，记录父实验 ID、冻结摘要及配置／任务差异 | 入队阶段 0 次外部调用。Worker 领取后实际执行，产生新 Attempt，历史使用量留在原记录 |

## 可复跑的 fixture

从仓库根目录准备 PostgreSQL，配置 `RUNPROOF_DATABASE_URL`，使用装有仓库依赖的解释器。对已有数据库执行 `db-init`，应用迁移 008。

```bash
.venv/bin/python -m runproof db-init
mkdir -p runtime
.venv/bin/python -m runproof freeze examples/fixture-manifest.json \
  examples/fixture-tasks.json > runtime/history-fixture.json
parent=$(.venv/bin/python -c 'from uuid import uuid4; print(uuid4())')
.venv/bin/python -m runproof enqueue runtime/history-fixture.json --experiment-id "$parent"
.venv/bin/python -m runproof work-once "$parent"

.venv/bin/python -m runproof trace "$parent" --task lookup-ok
.venv/bin/python -m runproof replay-fixture "$parent" --task lookup-ok

child=$(.venv/bin/python -c 'from uuid import uuid4; print(uuid4())')
.venv/bin/python -m runproof rerun "$parent" --new-experiment-id "$child"
.venv/bin/python -m runproof work-once "$child"
.venv/bin/python -m runproof trace "$child" --task lookup-ok
```

固定 `--new-experiment-id` 可以安全重试同一次入队；已存在的 ID 必须匹配冻结快照和父实验。可通过 `--snapshot` 传入同一 adapter 的另一份冻结快照，记录配置字段、任务增删及改动。有远端调用可能的 RAG／RepoFix 模式须显式提供 `--allow-external`。父实验尚未结束或远端结果待核对时会拒绝排队。实际运行仍经 `work-once` 启动；历史使用量不会写进子实验。

## 证据口径

- Attempt 事件在原状态事务内写入，记录领取、进程登记、心跳、租约过期、取消、结果接受、迟到结果拒绝和清理。每个 Attempt 的 `seq` 由数据库序列化写入，`occurred_at` 供观察使用。排队期间取消的 Job 可能没有 Attempt，可直接查看 Job 的取消时间。
- 迁移前的 Job、结果和评分照常回看，`recorded_from_claim` 为 false 时表示事件覆盖不完整。确定性回放要求具备领取开始的完整 fixture 记录，以及当时提交的结果摘要。
- 回放可使用成功、失败和限时结束的 fixture 记录。对于有多次 Attempt 的任务，它要求旧 Attempt 已过期、最多一份接受结果、最终 Attempt 与 Job 指针匹配。已保存的结果若被改动，回放会拒绝证据。
- `trace` 包含原始结果及历史用量。fixture 和公开参考模式的模型费用为零；真实远端响应若无计费数据，费用保留 `null`。本轮没有用公开模型服务验证真实重跑；HTTP 侧以本机可计数的 RAG 替身为证据。 [回放实现](../runproof/history.py) · [HTTP 和 PostgreSQL 回归](../tests/test_history.py)
