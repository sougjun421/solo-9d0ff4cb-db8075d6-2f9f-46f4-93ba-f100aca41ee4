# 夜间对账文件交付演练（Kubernetes Job 本地版）

用 Flask + Docker Compose 在本地复刻一个夜间对账 Job 的交付流程：主容器生成对账文件，
边车把文件上传到本地目录，值班员只有在**同一次运行的主容器成功退出、且文件完整上传**
之后才能看到成功并下载。

## 一、交付规则（需求 → 实现）

| 需求 | 实现 |
| --- | --- |
| 样例主容器生成对账文件 | `producer` 服务按 `(run_id, attempt, lines)` 确定性生成 CSV，原子写入共享卷 |
| 边车实际上传到本地目录 | `sidecar` 服务把文件流式复制到 `data/uploads/<run>/attempt-<n>/`，复制后回读校验 SHA-256 + 字节数 |
| 网页可启动样例 | `POST /api/runs`，控制台表单可选文件名、行数、先后顺序、延迟、退出码、上传失败 |
| 可安排主容器退出与上传完成的先后 | `order=main_first` 或 `sidecar_first`；另有 `main_delay` / `upload_delay` 微调 |
| 可模拟上传失败 | `upload_fail_once`，边车首次上传直接报失败并进入 `retrying` |
| 主容器成功 + 上传完整才成功并开放下载 | 状态机只有 `PUBLISHED` 同时满足两者；下载路由按一次性 token 校验，未发布一律 404 |
| **启动前验卷（“验卷后启动”）** | `POST /api/preflights`：提交参数后先在 10 秒窗口内探测两段卷读写，全部通过才按提交时的参数创建 Job；详见第一节末 |
| 主容器成功但上传失败时可直接重传原文件 | `POST /api/runs/<id>/retry-upload`：只重新领取同一 attempt 的上传任务，源文件仍是原文件（校验值不变） |
| 主容器失败立即可重跑 | 失败即进入 `main_failed`，`can_rerun=true`，`POST /runs/<id>/rerun` 新开 attempt |
| 失败轮次文件不发布 | 主容器失败时把该 attempt 目录移入 `data/rejected/`，并删除暂存上传；发布目录永不写入 |
| 迟到上传不能改新一轮状态/文件 | 每个 attempt 有独立 `attempt_token`，每次上传有独立 `upload_token`；结果必须回显两者，否则丢弃；发布文件按 `run+attempt` 分目录 |

## 二、验卷后启动（卷预检）

控制台默认按钮现在是 **“验卷后启动”**。它不会立刻创建 Job，而是先把表单参数暂存为一次
*预检*（preflight），在提交后 **10 秒**窗口内完成两段独立的读写探测：

| 段 | 写入方 | 读回方 | 目录 |
| --- | --- | --- | --- |
| 源文件目录 | 主容器（producer） | 边车（sidecar） | `runs/<run_id>/attempt-1/.probe-<token>` |
| 上传暂存目录 | 边车（sidecar） | 控制端（Flask 进程） | `uploads/<run_id>/attempt-1/.probe-<token>` |

* 探测内容在**提交时**生成（probe_id + 随机 nonce），读回方必须逐字节比对本次内容，
  旧探测、别次提交的探测都过不了。
* 两段互不阻塞：一段写入失败或迟迟无回报，另一段仍会继续完成自己的写入/读回。
* 四个检查（写源、读源、写暂存、读暂存）**全部成功且都在 10 秒内**，控制端才按
  **提交时暂存的参数**调用真正的 `create_run` 创建 Job。控制端自己推进判定，
  所以**关闭网页也照常创建**（页面只是轮询 `/api/preflights/<id>` 展示结果）。
* 写入失败、读回内容不符、到点仍缺回报：本次**不创建 Job**，网页按段显示每个检查的
  通过/未通过/缺回报与原因。
* 每次提交有唯一 `probe_id` 与 `probe_token`；一旦判定为通过/不通过，之后到达的迟到/重复/
  伪造回报返回 409 并记 `report-ignored`，**不会多建 Job，也不会改变已结束的判定**
  （创建的 run_id 也已在提交时预留，同一提交不可能建出第二个 Job）。
* 探测文件名为 `.probe-*`，判定后延迟清理，**不进入**发布目录，也不参与交付或下载。
* 已有 Job 完全不受预检影响：预检只占用自己的暂存 run_id，不进入运行表。
* 直接调用 `POST /api/runs`（控制台的“直接启动（不验卷）”）仍保留原行为，便于对照。

预检默认 10 秒，可用 `DRILL_PREFLIGHT_TIMEOUT` 覆盖。测试/演练用的故障注入为
`DRILL_PREFLIGHT_FAULT="<check>=fail|hang[,...]"`，`check` 取
`main_write｜sidecar_read｜sidecar_write｜control_read`。

## 三、架构

```
                     HTTP（领任务 / 回结果）
  producer 进程  ───────────────────────────►  control (Flask, gunicorn 1 进程多线程)
  主容器：生成文件                              运行状态机（内存）
       │                                          │  发布：原子 rename
       │ 共享卷 /data（相当于 Pod 的 emptyDir）      ▼
  sidecar 进程  ───────────────────────────►  /data/runs|uploads|published|rejected
  边车：复制到 uploads 并校验，回报成功/失败
```

* **compose 模式**：`control`、`producer`、`sidecar` 是三个独立服务，共用一个镜像
  `recon-drill:local`，通过 `command` 区分角色；worker 走 HTTP 领取任务，文件内容只走共享卷。
* **单进程模式**：`flask run` / pytest 时 `DRILL_SCHEDULER=1`，`InProcessWorkers` 以线程
  运行**同一份** producer/sidecar 代码（`StoreClient` 替代 `ApiClient`），所以功能等价、无需容器运行时。
* 状态机在 `app/state.py`；容器逻辑在 `app/workers.py`；HTTP 契约在 `app/__init__.py`。

### 状态

`producing → (uploading) → awaiting_main / produced → published`；失败分支 `main_failed`，
上传失败为 `retrying`。终态 `published` / `main_failed` 不再接受任何 exit/upload 结果。

### 并发的关键约束

1. **attempt_token**：每轮重跑换新 token。旧轮的 exit / produced / upload 结果全部视为 stale。
2. **upload_token**：每次上传换新 token，只有当前 token 的结果被采纳；重复/已被接管的结果丢弃。
3. **发布原子性**：先写 `.part`、`fsync`、再 `os.replace` 到 `published/<run>/attempt-<n>/`；
   发布前再次比对 staging 与 produced 的 SHA-256/大小。
4. **失败隔离**：`_fail_attempt` 先置 `main_failed`、清空 upload token、隔离文件，再记日志；
   任何此时到达的上传结果都返回 `accepted=false`。
5. **租约回收**：边车崩溃不回报时，120s 后上传租约到期，记失败并允许重新领取；主容器进程消失时
   180s 后生产者租约到期，任务可被健康 worker 重新领取。两种情况下旧 token 都立即失效。

## 四、启动

### Docker Compose（正式方式）

```bash
docker compose up --build
# 打开 http://localhost:8080
```

三个服务：`control`（Web + 状态机）、`producer`、`sidecar`。数据在 `drill-data` 卷中。
`DRILL_WORKER_TOKEN` 默认 `local-drill-worker`，可用环境变量覆盖；`DRILL_PORT` 可改 Web 端口。

> `control` 必须保持 **单进程多线程**：运行记录在内存里，`--workers 1 --threads 8` 是刻意的。
> 多进程会让各进程看到不同的运行表。

### 无容器运行（本环境实测用）

```bash
python3 -m venv .venv                 # 若系统无 ensurepip，见下
.venv/bin/python -m pip install -r requirements.txt pytest
# 无 ensurepip 时：
#   python3 -m venv --without-pip .venv
#   curl -sS -o /tmp/get-pip.py https://bootstrap.pypa.io/get-pip.py
#   .venv/bin/python /tmp/get-pip.py

# 单进程模式（UI 和 worker 线程同一个进程）
DRILL_SCHEDULER=1 DRILL_DATA_DIR=./data .venv/bin/flask --app app.wsgi run

# 或 compose 同构：gunicorn 控制面 + 两个独立 worker 进程
DRILL_SCHEDULER=0 DRILL_DATA_DIR=./data .venv/bin/gunicorn --bind 0.0.0.0:8080 \
    --workers 1 --threads 8 app.wsgi:app
DRILL_DATA_DIR=./data .venv/bin/python -m app.worker_main --role producer --api http://127.0.0.1:8080
DRILL_DATA_DIR=./data .venv/bin/python -m app.worker_main --role sidecar  --api http://127.0.0.1:8080
```

## 五、实测结果

见 `HANDOFF.md`（收尾核对）中的实测记录与命令输出摘要。测试命令：

```bash
.venv/bin/python -m pytest tests -q          # 36 passed
.venv/bin/python -m scripts.interleave_drill --seed 7   # 交错演练
.venv/bin/python scripts/preflight_drill.py --api http://127.0.0.1:8080 --scenario pass
# 其余场景：leg-fail / readback-fail / silent（控制面带 DRILL_PREFLIGHT_FAULT 重启）
```

## 六、目录

```
app/__init__.py     Flask 工厂、UI 与 worker HTTP 接口
app/preflight.py    验卷后启动：两段卷探测、10 秒判定、按提交参数建 Job
app/state.py        运行状态机 + 文件发布/隔离（线程安全）
app/workers.py      主容器/边车逻辑，ApiClient 与 StoreClient
app/orchestrator.py 单进程模式的 worker 线程
app/worker_main.py  compose 中 producer/sidecar 的入口
app/sample.py       确定性对账文件生成
app/wsgi.py         gunicorn 入口
scripts/interleave_drill.py  迟到结果/重传/重跑交错演练
scripts/preflight_drill.py   验卷实跑（通过/单段失败/读回失败/缺回报）
tests/test_drill.py 端到端 + 状态机单测
tests/test_preflight.py 验卷端到端 + 判定/迟到回报/并发单测
Dockerfile / docker-compose.yml
```
