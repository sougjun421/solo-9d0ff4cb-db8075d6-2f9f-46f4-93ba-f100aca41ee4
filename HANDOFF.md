# 交接说明：夜间对账文件交付演练

本文件记录实现要点、实测证据与遗留项。代码入口见 `README.md`。

## 1. 实现

### 1.1 组件

| 组件 | 文件 | 作用 |
| --- | --- | --- |
| 状态机 / 发布器 | `app/state.py` | 内存运行表，线程安全；attempt/upload 双 token；原子发布、失败隔离 |
| 卷预检 | `app/preflight.py` | 验卷后启动：两段探测、10 秒判定、按提交参数原子建 Job、迟到/重复回报隔离 |
| Flask 控制面 | `app/__init__.py` | 控制台页面、运行 API、预检 API、worker HTTP API、下载路由 |
| 容器逻辑 | `app/workers.py` | 主容器/边车逻辑；`ApiClient`（compose）与 `StoreClient`（单进程/测试） |
| 单进程编排 | `app/orchestrator.py` | `flask run`/pytest 时把同两份 worker 逻辑跑成线程 |
| worker 入口 | `app/worker_main.py` | compose 中 `producer`/`sidecar` 服务入口 |
| 样例文件 | `app/sample.py` | 由 `(run_id, attempt, lines)` 确定性生成 CSV |
| 编排 | `Dockerfile`、`docker-compose.yml` | control + producer + sidecar 三服务，共享 `drill-data` 卷 |
| 测试 | `tests/test_drill.py` | 19 项，端到端 + 状态机 + 并发 |
| 交错演练 | `scripts/interleave_drill.py` | 迟到结果 / 重传 / 重跑随机交错 |

### 1.2 状态转换

```
producing ──upload done, main running──► awaiting_main ──main exit 0──► published
    │                                        │
    └──main exit 0, upload pending──► produced ──upload done──► published
    │
    ├──upload in flight────────────────► uploading ──fail──► retrying ──retry──► published
    │                                                    └──(retry 仍失败)──► retrying
    └──main exit != 0 / exit 0 无文件────► main_failed ──rerun──► producing(attempt+1)
```

* 只有 `published` 同时具备「本轮 main exit 0」与「本轮上传已校验完整」，也只有它渲染下载链接。
* `main_failed` 是终态：失败轮不发布，只有 `rerun` 能开启新一轮。

### 1.3 迟到结果隔离（需求核心）

* 每次 attempt 生成 `attempt_token`，每次上传生成 `upload_token`。
* `complete_upload` 顺序判断：**attempt 是否仍为当前轮** → 运行是否已终态 → upload token 是否仍为当前。
  旧轮结果返回 `accepted=false / stale attempt`，绝不改状态与文件。
* 发布目录 `published/<run>/attempt-<n>/` 按 attempt 分目录，旧轮迟到上传即使绕过 token（例如人为调用）也不会覆盖新轮文件。
* 主容器失败时 `_fail_attempt` 立刻：置 `main_failed` → 清 upload token → 把 attempt 目录移入 `rejected/` → 删除 `uploads/` 暂存；随后到达的上传结果全部被丢弃。
* 生产者/上传者都有租约（producer 180s、upload 120s），worker 崩溃不会把运行永久卡住；租约过期后旧 token 自动失效。

### 1.4 文件校验链

生成（sha256 上报）→ 控制面回读共享卷核对 → 边车复制后回读核对 → 控制面发布前再核对。
任一步不符即上传失败，不会发布。下载地址含一次性 token，未发布/轮次过期一律 404。

### 1.5 验卷后启动（`app/preflight.py`）

启动表单的主按钮先提交一次**预检**，不直接建 Job：

| 检查 | 写入方 | 读回方 | 落盘位置 |
| --- | --- | --- | --- |
| `main_write` | 主容器 | — | `runs/<run_id>/attempt-1/.probe-<token>` |
| `sidecar_read` | — | 边车（逐字节比对本次内容） | 同上 |
| `sidecar_write` | 边车 | — | `uploads/<run_id>/attempt-1/.probe-<token>` |
| `control_read` | — | 控制端（Flask 进程，逐字节比对） | 同上 |

* 提交时即生成 `probe_id`/`probe_token`/随机内容并**预留 run_id**，四个检查都成功后
  `create_run(run_id=预留, plan=提交时的 plan)` 才把 Job 放进运行表；判定由控制端
  监控线程推进（50ms tick），所以关闭网页不影响创建。
* 两段独立：worker 的探测循环对每个 check 单独 claim（`app/workers.py` 的
  `run_probe_loop`）；一段失败/缺回报不会中止另一段。
* 统一判定：全部 ok → 通过；任一 failed 且无 pending → 失败；到 10 秒仍 pending →
  记 `no report before the deadline`、该段失败。通过还必须发生在 deadline 之前。
* 迟到/重复/伪造：`_resolve` 先比 token，再拒绝已判定（`report-ignored`，409）；
  `decided` 单次置位，`create_run` 用预留 run_id（重复即 `ValueError`），因此一次提交
  至多一个 Job，已结束判定不会被改写。
* 探测文件 `.probe-*` 判定后清理（失败时连空目录一起删），不进 `published/`，不参与交付。
* 生产/边车 worker 的探测线程：in-process 模式由 `InProcessWorkers` 起 4 条线程，
  compose 模式由 `worker_main` 为每个角色起一条 probe 线程。

## 2. 实测

环境限制：本机 **无 Docker/containerd、无 root、user namespace 被禁用**，无法真正 `docker compose up`。
因此采用与 compose **同构**的方式实测：gunicorn 单进程多线程控制面 + 两个独立 `worker_main` 进程，
通过 HTTP 领任务、共享同一数据目录；另用单进程 `flask run` 验证线程模式；并用真实回归测试覆盖状态机。

### 2.1 自动化测试

```
$ .venv/bin/python -m pytest tests -q
36 passed in 13.22s
```

覆盖：
- 主容器先退出→边车上传→发布，且下载内容 sha256 与生成一致（行数、Content-Type 校验）；
- 边车先传完→停在 `awaiting_main`、不可下载→主容器退出 0 后才发布；
- 上传失败→`retrying`、不可下载→`retry-upload` 重传**原文件**（published_sha256 等于 produced_sha256，attempt 仍为 1）；
- 主容器失败→`main_failed`、不可下载、可立即重跑→attempt 2 发布，history 记录 attempt 1；
- 失败轮次文件进入 `rejected/`、原字节不变；暂存被删除；
- 旧轮迟到上传在重跑后到达→`stale attempt`，不改状态/文件；重放同一结果仍被拒；
- 上传 token 被新上传接管后，旧结果 `stale upload`；
- 先上传后主容器失败→不会发布；
- 篡改暂存文件→校验失败→`retrying`；
- 并发 8 个 claim 只有一个拿到上传任务；6 个并发上传结果只有一个 `accepted`，`published` 事件仅 1 条；
- worker 接口缺少 token 一律 401；HTTP worker 客户端完整往返（produced/exit/upload）。

验卷（`tests/test_preflight.py`，17 项）新增覆盖：
- 四检查全过→按提交参数建**恰好一个** Job（文件名/行数/order/退出码/注入失败标志一致），
  且该 Job 照常主容器+边车走完并发布；`published/`、`runs/`、`uploads/` 无 `.probe-*` 残留；
- 不轮询预检时 Job 仍会被创建（关闭网页照办）；
- 单段失败（`sidecar_read`、`main_write`、`control_read` 三种注入）→不建 Job，**另一段仍完成
  全部检查**并在结果里显示为通过；
- 边车写暂存缺回报→等到 deadline 才判失败，源段仍是 2/2 通过；控制端读回标为缺回报；
- 判定后迟到/重复/伪造 token 回报→`accepted=false`，不建第二个 Job、判定与 run_id 不变；
- 四检查刚齐但已过 deadline→不通过、不建 Job；
- 已有 Job 与待判定预检并存时，已有 Job 正常发布，预检在期间不建 Job；
- 预检路由缺 token 401；HTTP 预检 claim/report 全链路往返（compose 传输同构）；
- 非法表单 400 且不留下预检/运行记录。

### 2.2 交错演练

```
$ for s in 1 2 3 4 5 6 7 11 42 99 123 2024; do \
    .venv/bin/python -m scripts.interleave_drill --seed $s >/dev/null || echo FAIL; done
（12 个种子全部通过）
```

演练固定剧情：attempt 1 主容器失败且上传结果被扣留 → 立即重跑 → 旧结果迟到被拒 → attempt 2 首次上传注入失败 →
重传原文件 → 成功发布 → 同一结果重放被拒 → 跨运行下载 token 无效 → 30 步随机交错后断言：若已发布，则
published 文件 sha256 与磁盘一致且 main exit 为 0。

### 2.3 compose 同构实跑（HTTP，两个独立进程）

控制面 `gunicorn --workers 1 --threads 8 app.wsgi:app`，producer/sidecar 各自 `python -m app.worker_main`。

| 场景 | 实测结果 |
| --- | --- |
| A 主先退、后上传 | `published`，下载 HTTP 200、字节数一致、sha match: yes |
| B 边车先传完 | 中途 `awaiting_main`（`uploaded=true, downloadable=false`）→ 主退出后 `published` |
| C 上传失败后重传 | `retrying`（可重传、不可下载）→ 重传后 `published`，`retry shipped original: yes` |
| D 主容器失败后重跑 | `main_failed`（可重跑、无 published）→ attempt 2 `published`，history 收录 attempt 1 |
| E 失败轮下载 | 404 |
| F 边车先传完但主容器失败 | 最终 `main_failed`，rejected 目录有该轮文件、staging 被删、该轮 `published` 事件数 0 |
| G 上传在途时主容器失败并重跑 | 中途 `uploading` → `main_failed` → 重跑 → attempt 2 `published`；旧上传迟到后 `upload-ignored`，published sha 不变 |
| H 连续失败 3 次后成功 | attempt 5 `published`，history 为 [1,2,3,4] |

磁盘布局实测（截取）：

```
published/97b62b9f0783/attempt-2/reconciliation.csv
rejected/97b62b9f0783/attempt-1/reconciliation.csv
runs/97b62b9f0783/attempt-2/reconciliation.csv
uploads/97b62b9f0783/attempt-2/reconciliation.csv
```

失败轮只有 `rejected/`，没有 `published/`，与新轮 attempt 目录互不覆盖。

而且验证了单进程 `flask run`（`DRILL_SCHEDULER=1`）：边车先传完时 `awaiting_main/uploaded=true/downloadable=false`，
主退出后转 `published`，与 compose 同构路径行为一致。

### 2.4 验卷后启动：compose 同构实跑

同样用 gunicorn 控制面 + 独立 producer/sidecar 进程，脚本 `scripts/preflight_drill.py`
通过 HTTP 提交、轮询结果并断言。故障用控制面环境变量
`DRILL_PREFLIGHT_FAULT`（同构于容器环境变量）注入，每轮重启控制面。

```
$ # 默认 10 s 窗口，无故障
$ python scripts/preflight_drill.py --scenario pass
[PASS] pass verdict: verdict=passed elapsed=0.205s remaining-window-respected=True
[PASS] pass legs: source={'main_write': 'ok', 'sidecar_read': 'ok'} staging={'sidecar_write': 'ok', 'control_read': 'ok'}
[PASS] exactly one job, submitted plan: runs=1 plan.order=sidecar_first
[PASS] created job delivers: phase=published sha=7aca0a323934
[PASS] download matches: 1980 bytes, 38 lines (header + 37)
[PASS] probe files not delivered: no .probe-* under /tmp/drill/data/published
scenario pass: OK

$ # DRILL_PREFLIGHT_FAULT=sidecar_read=fail   单段（源段读回）失败
[PASS] sidecar read-back injected failure verdict: verdict=failed failures=['source/sidecar_read: read-back failed: forced failure (fault injection)']
[PASS] sidecar read-back injected failure check status: source={'main_write': 'ok', 'sidecar_read': 'failed'}
[PASS] sidecar read-back injected failure other leg still checked: staging={'sidecar_write': 'ok', 'control_read': 'ok'}
[PASS] sidecar read-back injected failure no job created: runs unchanged at 0
scenario leg-fail: OK

$ # DRILL_PREFLIGHT_FAULT=control_read=fail   控制端读回失败
[PASS] control read-back injected failure verdict: verdict=failed failures=['staging/control_read: read-back failed: forced mismatch (fault injection)']
[PASS] control read-back injected failure check status: staging={'sidecar_write': 'ok', 'control_read': 'failed'}
[PASS] control read-back injected failure other leg still checked: source={'main_write': 'ok', 'sidecar_read': 'ok'}
[PASS] control read-back injected failure no job created: runs unchanged at 0
scenario readback-fail: OK

$ # DRILL_PREFLIGHT_TIMEOUT=3 DRILL_PREFLIGHT_FAULT=sidecar_write=hang   缺回报
[PASS] silent verdict at the deadline: verdict=failed elapsed=3.06s timeout=3.0s
[PASS] silent: healthy leg still checked: source={'main_write': 'ok', 'sidecar_read': 'ok'}
[PASS] silent: missing check named: staging={'sidecar_write': 'failed', 'control_read': 'failed'}
[PASS] late report ignored, verdict unchanged: report-ignored events=1 runs=0
scenario silent: OK
```

（缺回报一轮把窗口缩短到 3s 以节省时间；10s 默认窗口由自动化测试覆盖，见
`test_missing_report_at_deadline_creates_nothing`。）

补充实测：
- **关闭网页照办**：`test_job_is_created_even_if_the_console_never_polls` 不轮询预检，Job 仍创建；
  实跑中判定由 gunicorn 进程的监控线程完成，与轮询无关。
- **并发提交不串号**：对运行中的控制面连续提交 10 次预检，10 次全部 `created=true`，
  运行记录恰好增加 10 条，各自 run_id 与提交时的参数一一对应。
- **迟到/伪造回报**：判定通过后再提交 `sidecar-write` 报告，返回 HTTP 409
  `stale probe token`，`created` 仍为 true、运行数不变。
- **探测文件不参与交付**：`published/`、`runs/`、`uploads/` 下均无 `.probe-*` 残留，
  下载文件行数与提交行数一致（header + 37 行）。

### 2.5 实测中发现并修复的问题

1. HTTP `claim-upload` 漏发 `upload_delay`，导致 compose 路径下「慢边车」旋钮失效（单进程路径正常）。
   改为控制面与 `StoreClient` 共用 `upload_job_to_dict`，并补测 HTTP 往返。
2. 旧轮结果到达时先命中「已终态」再判 attempt，归类为 `run already terminal`；调整判断顺序，
   现在准确报 `stale attempt`（并补重放断言）。
3. producer 进程崩溃会让运行永久停在 `producing`；补 producer 租约回收。
4. 边车崩溃后上传永久卡在 `uploading`；补上传租约，到期记失败并允许重新领取。
5. 预检 worker 报告用路由 id（`main-write`）寻址，而 claim 下发的是内部名
   （`main_write`），导致报告被当成未知检查丢弃、所有预检都等到 deadline 判失败；
   改为 claim 统一下发路由 id，并补 HTTP 往返测试。

## 3. 余项 / 未做

1. **未在真实 Docker 上执行 `docker compose up`**（本机无容器运行时：无 docker/containerd、
   无 root、user namespace 禁用）。`Dockerfile`/`docker-compose.yml` 已按 compose 规范编写并做了
   YAML 结构校验，验卷后的行为用**同构进程拓扑**实跑（gunicorn 控制面 + 两个独立 worker 进程，
   HTTP 领任务 + 共享数据目录）；镜像构建、健康检查、卷权限（镜像内 `drill` UID 10001）仍需
   首次在有 Docker 的机器上确认。`worker_main` 已为 producer/sidecar 各起一条预检探测线程，
   compose 的服务定义无需改动。
2. **预检故障注入是环境变量**（`DRILL_PREFLIGHT_FAULT`），不是每个 worker 自己的旋钮；
   实跑时需连同控制面一起重启才能切换。控制台没有暴露该开关，以免误用。
3. 预检状态与运行记录一样**只在内存**：控制面重启后未判定的预检丢失（此时也不会创建 Job）；
   已创建的 Job 记录同样丢失。跨重启恢复仍需要状态持久化。
4. 预检的 10 秒窗口是**服务端硬上限**（`DRILL_PREFLIGHT_TIMEOUT` 可改），不随网页存活；
   若 worker 全部离线，预检会在到点后判失败而不是无限等待。
5. **无鉴权/CSRF**：控制台与运行 API 面向本地演练，未做登录与 CSRF；worker 接口仅用共享 token。
6. **模拟而非真实 Kubernetes**：未使用 Job/Pod/emptyDir 资源，未接集群 controller；边车通过共享卷模拟 emptyDir。
7. **文件大小/分片**：上传是内存外的流式复制，但单文件元数据在全量 sha256 时需完整读一遍；
   超大文件（数十 GB）还需要分片与断点续传。
8. **清理策略**：`published/`、`rejected/`、`uploads/` 不会自动清理，长期运行需加保留策略。
