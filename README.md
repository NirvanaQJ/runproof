# RunProof

[GitHub 仓库](https://github.com/NirvanaQJ/runproof)

独立的 Agent 评测与可靠执行工作台。目标是让实验版本和预算可核对、运行状态可持久保存、质量判定可信、故障可定位，交付实验清单、任务与尝试记录、独立评分、版本比较报告及追溯证据。

**当前状态：独立 MVP、可靠执行、固定负载对照、RepoFix 公开适配、执行历史、校园 RAG 封存评测与本机 Compose 已验收。** 校园 RAG 在冻结配置下 10 道封存题各跑三轮，30/30 通过逐题核对。本地故障试验覆盖八类故障，正常负载用 100 个 fixture 比较串行和 1／2／4 Worker，每组三轮。 [校园 RAG 评测](docs/rag-evaluation.md) · [固定负载实验](docs/fixture-load.md) · [Compose 验收](#compose-验收)

## 范围与独立性（计划）

通过版本化 manifest 固定任务集、被测系统、模型配置、评分器与预算；持久保存 job/attempt 状态，用有界 worker 执行，独立评分并形成报告。运行是否完成、答案质量是否合格、评分器是否出错分别记录。

必须先能独立接入已有校园 RAG 的 HTTP 接口和确定性工具工作流 fixture，不重做 RAG 产品；实习版再接入 RepoFix 作为第三种被测对象。即使不启动 RepoFix，也应能完成 RAG＋fixture 的独立运行与验收。fixture 只是故障和副作用的控制变量，不包装成另一个 AI 产品。

不实现 Agent 决策、代码理解或补丁生成；不建设通用 DAG、训练平台、多租户云服务。计划边界是单机受控执行，不宣称未经验证的分布式高可用或任意外部副作用的 exactly-once。

## 技术栈与实现

- Python 和 FastAPI 提供 CLI 与本机 API，Psycopg 和编号 SQL 迁移负责 PostgreSQL 中的实验、任务和尝试记录。
- 自研最小实验协议、状态机、有界调度、租约、取消、条件结果提交、评分与故障归因；初期不引入 Redis、Kafka 或通用队列平台。
- 复用 Docker 与本地 artifact 存储，保存关联 ID、版本和证据 hash；执行长任务前结束领取事务。文件与数据库的一致性、孤儿产物处理均需验证。
- 允许 attempt 重复，以租约与 fencing token 拒绝过期结果；不能据此保证外部工具只执行一次。副作用不明且无法查询时进入待核对状态，不能盲目重试。

## 与 RepoFix 的关系

通过版本化 JSON 清单、CLI 输出和 attempt 产物与 RepoFix `v0.2.0` 交接。公开参考模式已经验收。RepoFix 负责自身有限 Loop 和工具容器，本项目只管理实验及 attempt 资源标识与核对，避免重复包装执行层。两个项目分别独立运行、发布，不互相导入内部模块，不共享内部源码，不使用 submodule 或符号链接耦合。

## 后续验收计划

先用已知正确／错误输出验证独立评分器，再对 RAG 固定文档与问题快照、核对答案要点及引用支撑；不能以 Agent 自报成功或引用 ID 存在代替质量判断。不同业务域分别评分，不强行合成一个可比总分。

用确定性 fixture 比较串行与有界并发，注入 worker 失联、落盘后提交前崩溃、过期回包、限流／超时、评分器崩溃、取消竞争及副作用响应丢失。计划核查：逻辑任务不无声消失、最终结果引用正确证据与评分版本、过期 attempt 不覆盖已接受结果、取消／完成仅一个终态。所有尝试、失败、费用及待人工核对项保留，人工核对不冒充自动恢复成功。

MVP 先完成 RAG＋fixture、版本冻结、持久状态、单 worker、基础评分和静态报告，只承诺识别中断；自动恢复在相应不变量与故障实验通过后才能声明。并发、实验次数、恢复时限与工时均为设计计划，不是当前成绩。轨迹回看不调用工具或模型；fixture 回放不等于真实环境重跑；live rerun 必须产生新记录并计算费用。

## 数据与发布约定

下列路径用于区分可公开证据和本地运行数据：

- `experiments/<id>/public/`：经审查的脱敏 manifest、汇总报告和小型复现证据，可以跟踪。
- `experiments/<id>/runs/`、`experiments/<id>/raw/`、`raw-logs/`、`raw-model-io/`：原始任务产物、长日志、模型原始请求响应和未脱敏记录，忽略并留在本地。
- `runtime/`、`workspaces/`、`container-data/`、`upstream/`：运行目录、数据库／容器数据和上游下载，忽略。
- 隐藏测试、RAG 私有真值与参考答案放在被测系统不可见的独立评分位置，以真实权限和挂载隔离；仓库内 `private/`、`answers/`、`hidden-tests/` 等忽略规则仅防止误收录，不能实现访问隔离。本轮不生成数据或答案。

[忽略规则](.gitignore)保留跟踪脱敏 `.env.example`、源码、测试、依赖与真实锁文件、数据库迁移和公开实验摘要的能力。个人岗位资料、学习记录和规划留在仓库外。

## 本地运行

从仓库根目录运行。冻结清单和执行单个任务只需 Python 标准库，已在 Ubuntu 的 Python 3.14.4 验证。HTTP 替身测试使用本机回环地址。

### 确定性 fixture

```bash
mkdir -p runtime
python3 -m runproof freeze examples/fixture-manifest.json examples/fixture-tasks.json > runtime/fixture.json
python3 -m runproof run runtime/fixture.json --task lookup-ok
python3 -m runproof run runtime/fixture.json --task lookup-missing
python3 -m runproof run runtime/fixture.json --task lookup-slow
python3 -m unittest discover -s tests -v
```

`freeze` 把清单和有序任务数组嵌入快照，对规范化 JSON 计算 SHA-256。`run` 在启动适配器前重算摘要，执行一条已冻结的任务，输出包含摘要、任务 ID 和状态的 JSON。退出码 `0` 表示执行完成，`1` 表示执行失败，`124` 表示超时，`2` 表示输入无效或摘要不匹配。执行超时时 CLI 终止并等待本地子进程退出。执行命令返回的原始结果含 `evaluation=NOT_RUN` 和 `quality=null`，评分通过独立命令完成。

### 校园 RAG

适配器调用带 Bearer 认证的非流式 `POST /api/qa/ask`，发送 `{"question": "..."}`。输出保留回答、原始 JSON 和按返回顺序去重的 `source_ids`。这些 ID 来自响应的 `sources[].doc_id`。正文的来源编号可以指向检索切片，无法用去重后的文档列表核对引用。响应没有用量字段，记录为 `usage=null`。 [RAG 问答路由](https://github.com/NirvanaQJ/RAG_design/blob/430ac07ea4b4949816d43f53c2a3ed6d36fd603e/backend/routes/qa.py#L14-L48) · [来源生成](https://github.com/NirvanaQJ/RAG_design/blob/430ac07ea4b4949816d43f53c2a3ed6d36fd603e/backend/rag_service.py#L122-L176)

接入已运行的测试服务时，将样例清单的模型、系统版本和数据集版本换成实际值，设置不含路径的 `RUNPROOF_RAG_BASE_URL` 和环境变量 `RUNPROOF_RAG_TOKEN` 后运行以下命令。服务版本和模型由操作者登记。真实请求会写入问答历史，并可能产生模型费用。客户端超时只确认本地等待结束，服务端处理状态需另行核对。

```bash
mkdir -p runtime
python3 -m runproof freeze examples/rag-manifest.json examples/rag-tasks.json > runtime/rag.json
python3 -m runproof run runtime/rag.json --task sample-question
```

### PostgreSQL 持久执行

准备一个已启动的 PostgreSQL 数据库和可创建 schema 的数据库用户。以下示例使用本地的 `runproof` 数据库，已验证 PostgreSQL 18.6 与 Psycopg 3.3.9。

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
export RUNPROOF_DATABASE_URL='postgresql:///runproof'
.venv/bin/python -m runproof db-init

mkdir -p runtime
.venv/bin/python -m runproof freeze examples/fixture-manifest.json examples/fixture-tasks.json > runtime/fixture.json
experiment_id=$(.venv/bin/python -c 'import uuid; print(uuid.uuid4())')
.venv/bin/python -m runproof enqueue runtime/fixture.json --experiment-id "$experiment_id"
.venv/bin/python -m runproof work-once "$experiment_id"
.venv/bin/python -m runproof status "$experiment_id"
```

`enqueue` 保存冻结清单并为每个任务创建一条 `QUEUED` 记录。使用同一个实验 ID 和快照重试会返回已有实验，换用新实验 ID 可重新运行同一套任务。每次 `work-once` 最多领取一条任务，先提交领取和 attempt 记录，再执行适配器，最后在同一个事务中保存执行终态和 JSON 结果。后续两次运行示例分别退出 `1` 和 `124`，两个结果仍可通过 `status` 查看。

`status` 列出排队、运行中、待核对及已完成的任务，并保留每次 attempt 的租约记录。

指定独立测试数据库可以运行整个测试套件，测试会在该库写入 fixture 实验记录。

```bash
RUNPROOF_TEST_DATABASE_URL='postgresql:///runproof_test' .venv/bin/python -m unittest discover -s tests -v
```

### 本机 API 与 Worker

用 Docker Compose 启动 PostgreSQL、迁移、API 和 Worker。API 只发布到本机回环地址，默认端口为 `8000`。数据库和 Worker 检查点使用独立卷，`docker compose down` 保留这些卷。迁移成功后才启动 API 和 Worker。 [Compose 启动顺序](https://docs.docker.com/compose/how-tos/startup-order/) · [部署配置](compose.yaml)

```bash
export RUNPROOF_POSTGRES_PASSWORD="$(python3 -c 'import secrets; print(secrets.token_urlsafe(32))')"
docker compose up --build -d
curl -fsS http://127.0.0.1:8000/health
```

已初始化数据库卷沿用创建时的密码。重复启动时使用该密码。通过 `RUNPROOF_API_PORT` 修改宿主机端口，通过 `RUNPROOF_WORKERS=2` 启用两个 Worker 槽位。两个槽位各有独立数据库连接，每条任务仍由原有适配器子进程执行。Worker 收到停止信号后结束领取，并等待已领取的任务保存结果。

使用宿主机的 PostgreSQL 时，安装服务依赖并完成迁移，然后在两个终端使用同一个 `RUNPROOF_DATABASE_URL` 启动 API 和 Worker。

```bash
.venv/bin/python -m pip install -r requirements-server.txt
export RUNPROOF_DATABASE_URL='postgresql:///runproof'
.venv/bin/python -m runproof db-init
.venv/bin/python -m uvicorn runproof.api:app --host 127.0.0.1 --port 8000
```

```bash
export RUNPROOF_DATABASE_URL='postgresql:///runproof'
.venv/bin/python -m runproof.service_worker --workers 2
```

创建实验会保存草稿并返回 `experiment_id` 和有序的 `job_ids`。提交相同的可选 `experiment_id` 与快照可以安全重试创建。启动后 Worker 才会领取任务，重复启动返回 `changed=false`。状态、取消和报告沿用 CLI 的数据库语义。

| 请求 | 用途 |
| --- | --- |
| `POST /experiments` | 提交包含 `snapshot` 和可选 `experiment_id` 的 JSON |
| `POST /experiments/{id}/start` | 启动已保存的草稿 |
| `GET /jobs/{id}` | 查看执行、评分、质量与 Attempt 历史 |
| `POST /jobs/{id}/cancel` | 请求取消排队或执行中的任务 |
| `GET /experiments/{id}/report?format=csv` | 导出已保存结果，`format=html` 可得到可读报告 |

以下示例只使用公开 fixture，API 模式与数据库状态可在 `/docs` 和 `/health` 查看。

```bash
origin=http://127.0.0.1:8000
mkdir -p runtime
python3 -m runproof freeze examples/fixture-manifest.json examples/fixture-tasks.json \
  | python3 -c 'import json, sys; json.dump({"snapshot": json.load(sys.stdin)}, sys.stdout)' \
  | curl -fsS -H 'Content-Type: application/json' --data-binary @- "$origin/experiments" > runtime/api-experiment.json
experiment_id=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["experiment_id"])' runtime/api-experiment.json)
job_id=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["job_ids"][0])' runtime/api-experiment.json)
curl -fsS -X POST "$origin/experiments/$experiment_id/start"
curl -fsS "$origin/jobs/$job_id"
curl -fsS "$origin/experiments/$experiment_id/report?format=html" > runtime/api-report.html
```

接入校园 RAG 时，为 API 和 Worker 设置 `RUNPROOF_ENABLE_RAG=1`，并为 Worker 设置可达的 `RUNPROOF_RAG_BASE_URL` 和 `RUNPROOF_RAG_TOKEN`。容器用 `host.docker.internal` 访问宿主机网关，RAG 后端需在容器可达的地址监听。启动 RAG 实验时显式传入 `?allow_external=true`。评分仍通过 CLI 完成，报告读取已持久化的评分。RepoFix 使用宿主机 CLI 管理其 Docker 资源。

#### Compose 验收

从仓库根目录运行验收入口。它新建独立的 Compose 项目，用本机 HTTP 替身接入校园 RAG，检查 fixture 独立评分、API 与 CLI 报告一致、Worker 等待在途任务后停止，以及容器重建后的数据库和检查点卷。结束后清理本次创建的容器和卷，报告与日志留在输出目录。

2026-12-05 使用 Docker Compose 2.40.3 验收。两槽 Worker 完成 fixture 和 RAG 替身任务，重建数据库、API 和 Worker 容器后，CSV／HTML 与重建前逐字节一致。RAG 替身在执行时收到一次请求，重建和导出期间外部模型调用为 0 次。

```bash
python3 -m scripts.verify_local_compose \
  --output "$(mktemp -d)/compose-evidence"
```

Docker 需要本机 sudo 认证时在交互终端加 `--sudo`。已安装独立 Compose 二进制时可用 `--compose-bin` 指定路径。

### RepoFix 适配器与独立 Coding 评分

已通过正式 RepoFix CLI 接入公开参考修复、产物管理和独立评分。复现使用固定快照与真实 Docker，默认零模型调用。 [复跑步骤与边界](docs/repofix-adapter.md)

### 任务租约

已有数据库先运行 `db-init`。迁移 004 增加租约和 attempt 令牌，并将租约前版本遗留的运行中任务标记为待核对。迁移 005 增加最近一次心跳时间。

每次领取有 30 秒初始租约，由 PostgreSQL 计时。运行中的 `work-once` 约每 5 秒尝试续租，成功后将租约延长至心跳时间之后至少 30 秒，并在 `status` 记录 `last_heartbeat_at`。任务仍按清单中的超时预算运行。续租和提交结果都需要匹配当前 Attempt ID、递增令牌及有效租约。数据库拒绝续租或返回错误时，worker 停止本地执行子进程。

租约失效后，下一次 `work-once` 为无外部副作用的 fixture 核对本地进程，确认退出或确认任务未派发后再重新领取。旧 attempt 的第一条迟到结果保存在 `status` 的历史记录中。评分和报告使用当前 attempt 的已接受结果。校园 RAG 请求可能已写入服务器历史或产生模型用量，过期时进入 `NEEDS_RECONCILIATION`。

### 取消任务

已有数据库先用 `db-init` 应用迁移 006。以下命令取消指定实验中的任务，并可通过 `status` 查询结果。

```bash
.venv/bin/python -m runproof cancel "$experiment_id" --task lookup-ok
.venv/bin/python -m runproof status "$experiment_id"
```

`cancel` 将排队或运行中的任务设为 `CANCELLED` 并记录 `cancelled_at`。重复提交、已完成的任务和处于 `NEEDS_RECONCILIATION` 的任务保留现有状态，返回 `changed=false`。取消与完成提交使用同一 Job 行锁，先提交的终态生效。

运行中的 worker 约每秒检查一次取消状态。发现取消后，worker 停止并回收本地执行子进程，记录 `cancel_acknowledged_at`，然后退出 `130`。可能已派发的 RAG 请求由 `remote_outcome_unknown` 标记，供后续核对。

### 故障后资源核对

已有数据库先用 `db-init` 应用迁移 007。可单独执行以下命令核对过期或已取消的 attempts。命令会处理符合条件的本地残留进程，并列出仍需人工核对的任务。

```bash
.venv/bin/python -m runproof reconcile "$experiment_id"
```

RunProof 在交付任务输入前登记本地 adapter 的进程身份。Linux 上，恢复时核对启动实例、PID 命名空间、进程的启动时间及 attempt 标记，再用 pidfd 结束仍存活的旧 adapter 并确认它已退出。`status` 的 attempt 历史保留清理结果。`UNVERIFIED` 表示身份或退出无法核实，任务留待核对。 [Linux pidfd 说明](https://man7.org/linux/man-pages/man2/pidfd_open.2.html)

本地进程退出与远端请求处理是两项记录。可能已派发的 RAG 请求在本地关闭后仍须核对远端历史和费用。自动回收当前覆盖 Linux 上的本地 adapter 进程，远端资源和跨主机回收待接入。

### PostgreSQL 断连与结果恢复

Worker 对数据库等待设上限。已经结束但提交结果未确认的 Attempt 会保留本地检查点，可在连接恢复后按原令牌核对。 [断连验收与恢复](docs/database-disconnect.md)

校园 RAG 或 RepoFix 的远端结果待核对时，按原 Attempt 检查本地状态、服务侧记录、产物与用量。 [单机运维演练](docs/database-disconnect.md#远端结果待核对)

### 故障实验

准备一个专用 PostgreSQL 测试数据库，并使用支持 pidfd 的 Linux 环境。每个试验使用独立实验 ID，写入测试库并保留记录。HTTP 场景只连接本机替身。输出路径须是新目录。

```bash
RUNPROOF_TEST_DATABASE_URL='postgresql:///runproof_test' \
  .venv/bin/python -m runproof.fault_matrix --repetitions 10 --output runtime/fault-matrix-01
```

| 场景 | 注入方式 | 验收结果 |
| --- | --- | --- |
| Worker 失联 | 终止父 worker，保留其 adapter，注入租约到期 | 确认旧进程退出后领取 attempt 2，并写入唯一正式结果 |
| 旧结果迟到 | 将旧租约置为到期，在新 attempt 完成后提交旧结果 | 续租与旧提交被拒，迟到结果留档，新结果摘要保持一致 |
| HTTP 429 | 本地返回 429 和 `Retry-After` | 保存单次失败，后续领取不重复请求 |
| HTTP 超时 | 本地服务收到请求后延迟回复 | 本地结果保持 `TIMED_OUT`，远端结果进入待核对，后续领取不重复请求 |
| 派发前崩溃 | Job 领取事务提交后杀掉 worker | 原 attempt 标记 `NOT_DISPATCHED`，新 attempt 写入唯一正式结果 |
| 结果落盘后崩溃 | 测试脚本将实际 adapter 结果写入并同步到文件，然后在数据库提交前杀掉 worker | 原文件摘要保持一致，新 attempt 复现同一结果并提交 |
| 写入后断开，可查询 | 本地替身提交 SQLite 记录后断开响应，提供查询接口 | 查询核对已提交的记录，测试脚本使用同一操作键复放，最终仍只有一条写入 |
| 写入后断开，不可查询 | 本地替身提交 SQLite 记录后断开响应，查询返回 404 | 原请求只发送一次，远端结果留在待核对列表 |
| 评分中断 | 杀掉评分进程，再注入一次评分异常 | 未提交的评分事务回滚，异常记为 `SCORER_ERROR`，用同一 attempt 的原始结果补评 |
| 取消与完成竞争 | 固定两种事务提交顺序，用 PostgreSQL 确认第二个操作等待同一 Job 行锁 | 只接受一个终态。取消先提交得到 `CANCELLED`，完成先提交则保留原结果 |

命令默认运行当前十个子场景，可重复传入 `--case` 只运行指定场景。`plan.json` 固定各用例的预期及恢复资格。 `trials.jsonl` 保存逐次原始证据，`trials.csv` 逐行记录可比较的结果，`summary.json` 分别汇总故障恢复、补评、唯一终态、已记录失败、经替身确认及待核对次数。输出检查点在 `checkpoints/`，评分参考在 `references/`，远端替身的写入记录在 `side-effects.sqlite3`。

恢复只按预先列为可恢复的 fixture 试验统计，计时从注入租约过期开始。可查询副作用由测试脚本核对并显式复放，RunProof 保留原始请求的待核对记录。落盘是故障实验的注入边界，正式执行结果继续保存于 PostgreSQL。

#### 默认租约自然到期

```bash
RUNPROOF_TEST_DATABASE_URL='postgresql:///runproof_test' \
  .venv/bin/python -m runproof.fault_matrix --natural-lease --repetitions 3 --output runtime/fault-natural-lease-01
```

这个模式单独运行 `worker-lost`。默认租约为 30 秒，fixture 运行 35 秒，使旧 adapter 在租约到期时仍存活。脚本在发出 `SIGKILL` 前以 PostgreSQL 时钟记下故障起点，并终止父 worker。脚本先调用一次 `work-once`，确认到期前无法领取且旧进程不会被提前回收。到期后再次调用普通 `work-once`，回收旧进程并领取新 attempt。两次调用之间只读观察租约。

`trials.csv` 和 `summary.json` 分别记录故障到租约到期、故障到新 attempt 领取、故障到完成提交的耗时。60 秒目标按**新 attempt 领取时间**验收。重新执行 35 秒 fixture 的时间计入完成耗时。实验还确认回收发生在领取前，旧 attempt 的迟到结果只进入历史记录，新结果摘要保持一致。每轮约需 65 秒。

#### 与无持久状态执行器对照

```bash
RUNPROOF_TEST_DATABASE_URL='postgresql:///runproof_test' \
  .venv/bin/python -m runproof.fault_matrix --compare-stateless --repetitions 10 --output runtime/fault-comparison-01
```

每一对共用同一个冻结输入、adapter、故障边界和操作键，两个本地 HTTP 替身各用自己的写入账本。两组都只发一次有不确定结果的请求。可查询时由实验脚本执行外部核对和显式同键复放。评分器在独立进程中被杀，随后两组都显式重跑评分。对照组的调用者仍然运行，可以将内存里的原结果交给新评分器。

无状态执行器重启后没有待运行队列和可查询的输出检查点索引。调用者接收的结果按发布顺序覆盖。实验收集的检查点与原始记录不作为其重启输入。

- `comparison.csv` 逐对记录逻辑任务丢失、adapter 启动及重复派发、重复接受结果、旧结果覆盖、接受相互冲突的终态、远端待核对和人工补评。任务丢失表示观察结束时没有可查的执行结果或取消终态。重复派发按 adapter 启动计数，重复接受结果按被接受的执行结果计数。
- `comparison.json` 汇总全批和各场景的分母、计数、恢复耗时 p50/p95 和最大值。两组共享预声明的恢复资格，耗时只统计已恢复样本，无样本时为 `null`。耗时从加速注入租约过期开始。外部核对和补评单独报告。
- `trials.jsonl` 和 `stateless/trials.jsonl` 保存配对原始证据和冻结输入摘要，两个账本和检查点各自保留。失败的配对行保留在 CSV 中，退出码为 1。汇总保留失败数，结果计数来自有效配对。

### 固定负载性能对照

从同一份冻结 fixture 运行串行脚本和 1／2／4 个 RunProof Worker，保存逐任务结果、分位数与应用／数据库资源采样。完整命令、指标定义和独立核验见实验报告。 [固定负载实验](docs/fixture-load.md)

### 独立评分

沿用上节的数据库配置。已有数据库执行一次 `db-init` 即可应用评分迁移，之前保存的 fixture 结果也能用兼容的参考答案评分。以下实验有五条任务，依次退出 `0`、`0`、`0`、`1` 和 `124`。

```bash
.venv/bin/python -m runproof db-init
mkdir -p runtime
.venv/bin/python -m runproof freeze examples/fixture-scoring-manifest.json examples/fixture-scoring-tasks.json > runtime/scoring.json
experiment_id=$(.venv/bin/python -c 'import uuid; print(uuid.uuid4())')
.venv/bin/python -m runproof enqueue runtime/scoring.json --experiment-id "$experiment_id"
for expected in 0 0 0 1 124; do
  actual=0
  .venv/bin/python -m runproof work-once "$experiment_id" || actual=$?
  if [ "$actual" -ne "$expected" ]; then
    printf 'Unexpected worker exit: %s (expected %s)\n' "$actual" "$expected" >&2
    break
  fi
done
.venv/bin/python -m runproof score "$experiment_id" --reference examples/fixture-reference.json
.venv/bin/python -m runproof status "$experiment_id"
```

`score` 用单独提供的参考答案比对已保存的输出，无需再次执行任务。成功评分的质量结果为 `PASS` 或 `FAIL`。缺少参考答案、缺少输出或评分器异常时，`evaluation=ERROR`，`quality=null`。执行失败、超时或尚未完成的任务保留 `evaluation=NOT_RUN`。评分和质量读 `status` 里的任务级字段，`result` 保留原始执行记录。

同一个实验绑定评分器版本和参考答案 SHA-256，换参考答案时创建新实验。当前判定关联原 attempt 和结果摘要。已完成的评分可直接读取，评分器报错后可以用同一份参考答案重试。样例故意提供一条不匹配的参考答案并缺少另一条，预期 `passed=1`、`failed=1`、`errors=1`、`not_run=2`。`score` 有评分错误时退出 `1`，评分完成时退出 `0`，输入或配置无效时退出 `2`。

### 校园 RAG 人工评分

先用 `db-init` 应用评分迁移。在已执行的校园 RAG 实验里，准备与 manifest 数据集版本一致的参考文件，登记实际知识库快照版本，并为每题标注预期答复类型。应回答的问题需列出答案要点和可支持的文档 ID。应拒答的问题使用 `abstain`，要点和文档列表均为空。 [参考格式](examples/rag-review-reference.json) · [虚构语料与响应](examples/rag-review-fixture.json)

```bash
.venv/bin/python -m runproof db-init
.venv/bin/python -m runproof status "$experiment_id" > runtime/rag-status.json
.venv/bin/python -m runproof review-template "$experiment_id" --reference runtime/rag-reference.json > runtime/rag-review.json
```

审核者在 `rag-review.json` 填写 `reviewer`，根据 `rag-status.json` 中保存的答案和已冻结的文档原文逐题标注。保留模板中的参考答案摘要、Attempt ID 和结果摘要。可以只提交已审核任务，其他任务继续显示 `NOT_RUN`。

- `answer_points_met` 按参考答案顺序填写每个要点是否满足。
- `citations_supported` 确认答案实际引用的文档正文是否支持其结论。`supporting_doc_ids` 填写核对后的文档 ID。应拒答的任务保留 `null` 和空列表。
- `abstained` 记录答案是否明确表示现有资料不足，以及是否避免猜测。

```bash
.venv/bin/python -m runproof score "$experiment_id" --reference runtime/rag-reference.json --review runtime/rag-review.json
```

RunProof 保存三项判定、审核摘要和知识库版本。对需要回答的问题，已核对的文档须同时出现在保存的响应和参考答案中，审核者也须确认正文支持。`campus-rag-v2` 按证据组检查引用，要求版本比较题的每组都有正文支持。报告会显示各项结果。虚构样例可用 `RUNPROOF_TEST_DATABASE_URL` 运行 `python -m unittest discover -s tests -p test_rag_review.py -v` 复验。 [10/10 冻结评测与离线验收](docs/rag-evaluation.md)

### 回看、回放与真实重跑

`trace` 只读状态和事件，`replay-fixture` 按已记录事件核对终态，`rerun` 建立关联原实验的新队列，交给 Worker 实际执行。 [复跑与证据定义](docs/execution-history.md)

### 导出报告

使用已有的实验 ID。在上节复跑示例后，可以继续使用原来的 `experiment_id`。两种格式都以 UTF-8 输出。

```bash
mkdir -p runtime
.venv/bin/python -m runproof report "$experiment_id" --format csv > runtime/report.csv
.venv/bin/python -m runproof report "$experiment_id" --format html > runtime/report.html
```

CSV 每行对应一个任务，记录冻结清单版本、执行／评分／质量状态、错误码、Job 和 Attempt ID，以及可用的参考答案和执行结果摘要。HTML 汇总执行完成情况、评分覆盖率和已判定任务的通过率，展开任务的 **Trace** 可查看追溯信息。通过率分母为 `PASS + FAIL`，无质量判定时显示破折号。五条 fixture 样例的评分覆盖率为 `2 / 5`，通过率为 `1 / 2`。

导出从只读事务读取已保存的实验。对有评分记录的任务，导出前重算结果摘要并与 Verdict 核对。两种格式只包含追溯元数据，原始执行内容可用 `status` 查询。CSV 对具有公式前缀的文本单元格添加单引号。 [CSV 相关说明](https://community.owasp.org/attacks/CSV_Injection)
