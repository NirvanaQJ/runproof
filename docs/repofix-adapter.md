# RepoFix CLI 适配器与 Coding 评分

RunProof 通过已发布的 RepoFix `v0.2.0` CLI 执行固定公开任务，保持 RepoFix 自己的模型决策、补丁生成和测试容器。RunProof 管理 Experiment、Job、Attempt、执行时限、Docker 资源归属、产物摘要和独立 Verdict。两边通过版本化输入、CLI JSON 和文件交接。

## 复跑公开案例

准备 Linux、本地 PostgreSQL、Docker、[RepoFix v0.2.0](https://github.com/NirvanaQJ/repofix/releases/tag/v0.2.0) 的干净检出和公开 more-itertools 仓库完整历史。按 RepoFix 快速开始下载任务指定镜像。以下命令从 RunProof 根目录运行。

```bash
export RUNPROOF_DATABASE_URL='postgresql:///runproof'
export RUNPROOF_REPOFIX_CHECKOUT='/absolute/path/to/repofix-v0.2.0'
export RUNPROOF_REPOFIX_UPSTREAM='/absolute/path/to/more-itertools'
export RUNPROOF_REPOFIX_ARTIFACT_ROOT="$PWD/runtime/coding-artifacts"

.venv/bin/python -m runproof db-init
mkdir -p runtime
.venv/bin/python -m runproof freeze examples/repofix-manifest.json \
  examples/repofix-tasks.json > runtime/coding.json
experiment_id=$(.venv/bin/python -c 'import uuid; print(uuid.uuid4())')
.venv/bin/python -m runproof enqueue runtime/coding.json --experiment-id "$experiment_id"
.venv/bin/python -m runproof work-once "$experiment_id"
.venv/bin/python -m runproof score "$experiment_id" --reference examples/repofix-reference.json
.venv/bin/python -m runproof report "$experiment_id" --format csv
```

默认使用 RepoFix 检出目录下的 `.venv/bin/python`，可用 `RUNPROOF_REPOFIX_PYTHON` 指定其解释器。若本机 Docker 需要 sudo，在同一终端先运行 `sudo -v`，再设 `RUNPROOF_REPOFIX_DOCKER_SUDO=1`。适配器调用本机 Unix socket。检出、上游仓库、解释器和 artifact 目录是运维者提供的本地可信配置，任务 JSON 只可选择已登记的 case 和 mode。

公开样例以 `reference` 模式运行。先用 RepoFix 真实 CLI 确认旧快照失败，再导出公开上游参考提交的限定源码 patch。该案例用于验证跨项目执行及评分链路，模型调用数为零。

## 执行、独立评分与回收

- 固定源码提交、上游 base commit、Git 快照摘要、镜像摘要和评分器版本。运行结束后，将 `patch.diff` 与 `run.json` 先写临时文件，完成同步后原子改名，再将 Attempt UUID 与两个 SHA-256 写入数据库。事务提交前发生故障时，磁盘文件可能保留供核对。
- 评分读取对应 Attempt 的两个文件并验证 SHA-256，从固定旧版重新应用保存的 patch，调用公开 `examples.chunked_even.verify --patch`。在独立快照核对可见复现、独立目标、八项旧版回归和修改范围。正常执行后补丁可以得到 `FAIL`。缺产物、摘要不匹配或验证器异常得到 `ERROR`，并保留原执行结果。CSV/HTML 对 Coding 域显示模式、固定提交、补丁摘要和独立判定。
- RepoFix 保持自己的测试容器。RunProof 为其创建的容器加 Attempt 标签，记录本地过程身份，按标签回收并复查。若关闭或 Docker 创建结果无法确认，状态保留为待核对。过期的 RepoFix Job 无论是否声明模型均保守地保留待核对，避免重发潜在模型调用。fixture 与 RAG 保留原入口。
- 已实现显式启用的 `repair` 模式。它要求清单指定模型、任务模式为 `repair`，并设置 `RUNPROOF_REPOFIX_ALLOW_MODEL=1`、公开供应商的 `REPOFIX_QWEN_BASE_URL` 和本机 `DASHSCOPE_API_KEY`。此模式走 RepoFix B2 和固定 64,000 token 上限，可能产生费用。本轮真实验收范围是公开参考、错误及证据反例。进一步的真实模型、其他任务评分器、跨主机及通用文件回收仍待验证。

## 真实验收摘要

真实 PostgreSQL 18.6、Docker 和正式发布的 RepoFix `v0.2.0` 使用相同公开 case。参考补丁独立通过，一份人为构造的错误范围内补丁被独立评分为 `FAIL`；篡改和缺失文件均写入 `ERROR`，没有启动评分器。受控过期试验给 Attempt 登记本地进程和 Docker 容器，逻辑过期后通过 `reconcile` 确认二者均回收，Job 留待核对。四条评分记录和过期试验为单次工程验收。 [外部适配器](../runproof/repofix_adapter.py) · [独立评分](../runproof/coding_evaluation.py) · [复验脚本](../scripts/verify_repofix_public.py)
