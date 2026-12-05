# 固定 fixture 负载对照

2026-12-04，串行脚本与 RunProof（1／2／4 Worker）各三轮，每轮运行同一批 100 个确定性本地任务。1,200 次结果全部正确，失败、丢失和重复接受均为零。逐任务输出在各组完全一致。九场 PostgreSQL 试验各创建一个实验、100 个 Job 和 100 个唯一接受的 Attempt。实测峰值并发分别达到 1、2 和 4。

## 数据与环境

负载使用已有 `lookup-v1`，任务输入只有键和人工延迟。键 `status` 与 `version` 各 50 个，分别应返回 `ready` 和 `1`。20、60、150、300 ms 各 25 个，人工延迟中位数 105 ms。所有任务使用同一子进程执行入口，单任务时限 2.5 秒，不请求网络或模型。四组共用宿主 OS 与硬件，每轮改变组顺序。RunProof 每个 Worker 使用一条持久数据库连接，在独立 OS 进程中串行处理任务。

该次比较使用迁移 001–007 的产品快照。后续持久事件和本地提交检查点带来的额外写入开销尚未单独测量。

正式记录环境为 Ubuntu 26.04.1 LTS、Linux 7.0.0-44-generic、AMD Ryzen 7 6800H、16 个可用逻辑 CPU 和 14.31 GiB 物理内存。Python 3.14.4、Psycopg 3.3.9 和 PostgreSQL 18.6，经本地 Unix socket 连接。PostgreSQL 使用 128 MiB 共享缓冲区，`fsync`、同步提交和完整页写入开启。Worker 数是应用并发上限；该可信 fixture 实验使用宿主默认 CPU 与内存调度。冻结快照 SHA-256 为 `14c11b20e5dc6728c4ee0ed65f77e8d19ce4971fe8095cc1cdd1a39df44f8c31`。

## 结果

表中的每个值取三轮同组指标的中位数。延迟列为各轮 100 条记录按最近秩统计 p50／p95 后再取三轮中位数。每组 300 次任务均成功。

| 执行方式 | 批次时间（秒） | 吞吐（任务/秒） | 排队 p50／p95（秒） | 服务 p50／p95（毫秒） | 端到端 p50／p95（秒） |
| --- | ---: | ---: | ---: | ---: | ---: |
| 串行脚本 | 16.87 | 5.93 | 8.21／15.92 | 102.57／337.16 | 8.39／16.10 |
| RunProof 1 Worker | 17.25 | 5.80 | 8.39／16.25 | 101.55／337.91 | 8.57／16.44 |
| RunProof 2 Worker | 8.87 | 11.28 | 4.29／8.11 | 100.61／338.88 | 4.40／8.33 |
| RunProof 4 Worker | 4.72 | 21.17 | 2.19／4.15 | 104.15／339.40 | 2.32／4.29 |

| 执行方式 | 应用 CPU 时间（核秒） | PostgreSQL CPU 时间（核秒） | 应用峰值 RSS（MiB） | PostgreSQL 峰值 RSS（MiB） |
| --- | ---: | ---: | ---: | ---: |
| 串行脚本 | 4.25 | 0.00 | 75.91 | 123.26 |
| RunProof 1 Worker | 4.67 | 0.15 | 117.89 | 151.90 |
| RunProof 2 Worker | 4.54 | 0.18 | 199.97 | 166.61 |
| RunProof 4 Worker | 4.91 | 0.23 | 320.96 | 211.00 |

批次总耗时从驱动提交前开始，到全部任务结果收集、Worker 退出为止。RunProof 包含入队、Worker 启动、事务之内的持久提交和退出；事后读库和复算在计时外。所有任务一起到达。串行用单机单调时间记录到达、开始和完成，RunProof 使用同一 PostgreSQL 实例的实验创建、Attempt 领取和终态时间记录三个边界。排队是到开始，服务是开始到完成，端到端是到达到完成。丢失指观测结束时没有已接受的终态，重复指同一个 Job 存在多份已接受结果，失败包括已接受结果与预期不符。吞吐以正确完成数除以批次总时长。

应用 CPU 取驱动及已退出子进程的 CPU 时间；数据库取独立 PostgreSQL 进程树前后累计 CPU。RSS 每 25 ms 按进程树采样后取峰值，多个进程的共享页可能重复计入。串行试验不使用 PostgreSQL，表内该行的数据库数据是同一测试实例的后台空闲值。

单 Worker 比串行约多用 0.38 秒（2.3%），并消耗更多 CPU 与 RSS。100 个 Job 的入队事务在各 RunProof 组的三轮中位数为 3.2–3.7 ms。批次差异还包含 Worker 启动、领取和任务快照校验、进程登记、初始租约与 fencing 检查、结果提交及观测开销。本批 900 个持久 Attempt 没有跨越心跳间隔，续租成本未在本实验测量。各部分没有做独立消融。

2／4 Worker 的吞吐相对串行约为 1.90／3.57 倍。主要收益来自排队缩短；服务延迟 p95 大致维持在 337–339 ms，四 Worker 的应用进程树 RSS 显著更高。结论适用于单机、无故障、等待占主导的轻量 fixture。真实 RAG、模型限流、长任务续租、故障恢复时延和大型工作负载均使用各自证据。

## 复跑与验收

在 RunProof 根目录准备 Linux、已安装的 Python 依赖及一个由当前用户启动的专用本地 PostgreSQL 实例。数据库用私有 Unix socket 连通。在以下命令中替换 socket、端口、数据库名和该实例的 `postmaster.pid` 文件路径。

```bash
export RUNPROOF_TEST_DATABASE_URL='host=/path/to/private/socket port=55439 dbname=runproof_perf'
postgres_pid=$(head -n 1 /path/to/data/postmaster.pid)

.venv/bin/python -B -m runproof.load_benchmark \
  --postgres-pid "$postgres_pid" --output runtime/fixture-load
.venv/bin/python -B scripts/verify_fixture_load.py runtime/fixture-load
```

`plan.json` 在首轮前记录四组顺序、资源口径、环境、数据摘要和源码摘要；`snapshot.json` 保存完整任务，`source/` 保存本次实际源码。各轮目录内的 `raw.json`、Worker 回执与数据库状态提供逐任务证据，`summary.json` 与 `summary.csv` 保留每轮独立指标。核验器从原始记录重新实现计数与分位数计算，并核对跨组输出和数据库状态。本次验收另从真实数据库独立读取九个入队时刻及终态计数，均相符。 [运行器](../runproof/load_benchmark.py) · [独立核验](../scripts/verify_fixture_load.py)
