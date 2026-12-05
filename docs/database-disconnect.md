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
.venv/bin/python -m runproof work-once "$experiment_id"
```

[断连测试](../tests/test_db_disconnect.py) · [本地检查点](../runproof/pending.py) · [数据库提交](../runproof/store.py)
