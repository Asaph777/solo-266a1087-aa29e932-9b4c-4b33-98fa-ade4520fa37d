# CI 回环端口领用服务

并行集成测试场景下，CI 作业先向本服务**领用一个回环端口**写入客户端配置，
再通过本服务**启动测试 HTTP 进程**；服务只有在**从领用端口收到本次启动进程
本人的应答**后才向 CI 确认就绪。作业结束后端口被**归还**，归还在旧进程退出、
端口可重新绑定并被重新占住后才确认。

排查启动失败时，CI 不再反复拉取同一段 stderr：每个 worker 实例的 stderr 被
**按字节游标**采集进进程内共享日志存储，CI 凭 `job_id` + `instance_id` +
`cursor` 只取新增字节与下一游标；所有实例共享可配置的总字节上限，超限按
**全局最早采集字节优先淘汰**，一次读取的内容 / 下一游标 / 丢失范围取自同一
时点。作业重试或归还后，只要管理服务还在运行，仍可按**原实例号**续读。

- 控制面：FastAPI（单进程 uvicorn，内存态端口池 + 作业状态机 + 字节游标日志存储）
- 测试进程：`app/test_worker.py`，纯标准库 HTTP 服务，支持慢启动、故意启动
  失败、忽略 SIGTERM、SIGTERM 宽限、确定性日志洪泛（含不换行写入）等行为开关
- 部署：Docker Compose，默认一切绑定在容器内 `127.0.0.1` 回环地址；镜像内
  已装 `curl`/`jq` 并拷贝 `scripts/`、`tests/`，可直接在容器内执行走读脚本

## 目录结构

```
app/
  config.py        环境变量配置（端口段、超时、轮询间隔、日志总上限/页长）
  port_pool.py     端口池：领用即真实占用，归还时重新绑定确认
  manager.py       作业状态机 + 子进程监督（轮询 /health、身份核对、回收、日志排空）
  log_store.py     共享字节游标日志存储：跨实例 FIFO 淘汰、原子读页、丢失范围
  http_client.py   标准库实现的最小 HTTP/1.1 健康检查客户端
  test_worker.py   可慢启动/可失败/可日志洪泛的测试 HTTP 进程
  main.py          FastAPI 路由
scripts/
  api-examples.sh        可执行的 API 请求走读（curl/jq）
  log-cursor-demo.sh     可执行演示：跨实例淘汰 + 退出后续读 + 不换行排空
tests/
  test_integration.py  端到端 HTTP 套件 + 进程内状态机/日志存储/真实 worker 套件
Dockerfile
docker-compose.yml            默认部署（仅控制面发布到宿主回环；内置演示用小日志上限）
docker-compose.hostports.yml  可选叠加：把测试端口也发布到宿主回环
```

## 快速开始（Docker Compose）

```bash
docker compose up -d --build
docker compose ps
# 1) 原有全流程走读（容器内已带 curl/jq 与脚本）
docker compose exec allocator /srv/scripts/api-examples.sh
# 2) 日志游标专项演示：跨实例淘汰、进程退出后续读、不换行排空
docker compose exec allocator /srv/scripts/log-cursor-demo.sh
# 或从宿主直接调用控制面（控制面已发布到 127.0.0.1:8000）
curl -s http://127.0.0.1:8000/ports | jq
# 3) 容器内跑全部 99 项自检（会自启一个临时 uvicorn 与 3 个临时端口）
docker compose exec allocator python3 /srv/tests/test_integration.py
```

宿主上运行演示脚本（需宿主有 `curl`/`jq`）：

```bash
BASE_URL=http://127.0.0.1:8000 ./scripts/log-cursor-demo.sh
```

> `docker-compose.yml` 把 `LOG_TOTAL_MAX_BYTES` 设为 `6144`，刻意做成小上限，
> 让 `log-cursor-demo.sh` 的跨实例淘汰一眼可见。真实长期部署请调大（默认
> `262144`，例如 `LOG_TOTAL_MAX_BYTES=1048576`），或用自己的 compose override。

CI 客户端若运行在宿主上、需要直连测试端口，叠加发布端口的 compose 文件：

```bash
docker compose -f docker-compose.yml -f docker-compose.hostports.yml up -d --build
```

此时宿主可通过 `127.0.0.1:19000-19003` 访问容器内回环上的测试进程
（docker-proxy 转发；容器内部这些端口仍然只绑定在 `127.0.0.1`）。

### 本地无 Docker 运行

```bash
pip install -r requirements.txt
PORT_RANGE=19000-19003 BIND_HOST=127.0.0.1 \
  uvicorn app.main:app --host 127.0.0.1 --port 8000
BASE_URL=http://127.0.0.1:8000 ./scripts/api-examples.sh
LOG_TOTAL_MAX_BYTES=6144 BASE_URL=http://127.0.0.1:8000 \
  ./scripts/log-cursor-demo.sh   # 与 compose 相同的小上限演示
python3 tests/test_integration.py            # 自启服务并跑全部 99 项测试
```

## 配置项（环境变量）

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `PORT_RANGE` | `19000-19003` | 一小段可领用端口，支持 `a-b` 与逗号枚举 |
| `BIND_HOST` | `127.0.0.1` | 端口绑定地址，默认严格回环 |
| `POLL_INTERVAL` | `0.1` | 就绪轮询间隔（秒） |
| `HEALTH_TIMEOUT` | `1.0` | 单次 `/health` 连接/读取超时 |
| `STARTUP_TIMEOUT` | `30` | 启动就绪总超时，超时置 FAILED |
| `RELEASE_TIMEOUT` | `10` | 归还时等待端口可重新绑定的上限 |
| `RELEASE_SIGTERM_GRACE` | `1.5` | SIGTERM 后等多久升级 SIGKILL |
| `LOG_TOTAL_MAX_BYTES` | `262144` | **所有实例共享**的日志保留总字节上限；超限先淘汰全局最早采集的字节 |
| `LOG_READ_MAX_BYTES` | `65536` | 单次游标读取返回的最大原始字节（客户端可用 `limit` 取更小页） |
| `LOG_TAIL_LINES` | `20` | `GET /jobs/{id}` 的 `worker_stderr_tail` 返回的最新非空行数 |
| `LOG_DRAIN_TIMEOUT` | `2.0` | 归还时等待日志采集器读完管道残余的上限（不取消采集，不阻塞端口归还） |

> 仓库自带的 `docker-compose.yml` 把 `LOG_TOTAL_MAX_BYTES` 覆盖为 `6144`，
> 仅为让淘汰演示可复现；测试套件自启服务时使用代码默认值。

## API

| 方法/路径 | 作用 |
| --- | --- |
| `GET  /healthz` | 控制面存活 |
| `GET  /logs/config` | 日志预算配置与实时保留统计（`total_retained_bytes`/`instance_count`） |
| `GET  /ports` | 端口池快照（free/leased） |
| `POST /jobs/allocate` | 领用一个空闲且被真实占住的端口，返回 `job_id`/`port` |
| `POST /jobs/{id}/start` | 在领用端口上启动测试进程，默认阻塞到 READY/FAILED |
| `GET  /jobs/{id}` | 查询作业状态；附当前实例的 `log` 游标摘要与 `worker_stderr_tail` |
| `GET  /jobs/{id}/instances/{iid}/logs?cursor=0&limit=` | **字节游标读某一实例日志页** |
| `GET  /jobs/{id}/logs?instance_id=&cursor=0&limit=` | 同上；`instance_id` 缺省取作业当前实例 |
| `GET  /jobs/{id}/wait?states=READY,FAILED,RELEASED&timeout=30` | 长轮询等待状态 |
| `POST /jobs/{id}/release` | 停进程 → 排空日志 → 等端口可重新绑定 → 重新占住 → RELEASED |
| `GET  /jobs` | 全部作业（每条都带当前实例保留尾部） |

### 字节游标日志协议

每个实例的日志是一条从字节偏移 `0` 开始、单调增长的逻辑字节流。存储只保留
窗口 `[retained_from, retained_to)`；`retained_from` 是因全局上限被淘汰的
前缀长度，`retained_to` 是目前采集到的末尾。CI 的轮询循环固定为：

```bash
# 首次 cursor=0；之后用上一页的 next_cursor 继续
curl -s "http://$BASE/jobs/$JOB/instances/$INST/logs?cursor=$CUR" | jq .
```

响应（节选）：

```json
{
  "job_id": "08f1babb304f",
  "instance_id": "51774b54ee52",
  "cursor": 100,
  "content": "……本页 UTF-8 文本（字节游标按原始字节计）……",
  "content_bytes": 1984,
  "next_cursor": 4160,
  "retained_from": 2176,
  "retained_to": 4160,
  "lost": {"start": 100, "end": 2176, "bytes": 2076},
  "lost_bytes": 2076,
  "ended": true,
  "exit_code": 2
}
```

语义保证：

- **同一时点快照**：`content`、`next_cursor`、`lost` 在 `LogStore` 同一把锁内
  一次算出；不会出现内容属于旧时刻、游标属于新时刻的撕裂页。
- **正常续读**：`cursor >= retained_from` 时从 `cursor` 读起，`lost=null`，
  `next_cursor` 是本页末尾；CI 把它作为下一次的 `cursor` 即可只拿新增内容，
  不再重复收到同一段 stderr。
- **落后/被淘汰**：若 CI 的 `cursor < retained_from`，`[cursor, retained_from)`
  已被全局 FIFO 淘汰，响应给出 `lost` 区间，并直接从仍保留的
  `retained_from` 返回内容；用 `next_cursor` 续读即可，无需重连或重置。
- **实例不随重试/归还消失**：重试产生新 `instance_id`，旧实例的日志记录仍在；
  `release` 只停进程与归还端口。管理服务不重启，任意历史实例都可用原号查询
  （直到其字节被共享上限淘汰——淘汰的是字节，不是实例元数据）。
- **结束标记**：worker 进程退出后，采集协程先把管道 EOF 前剩余字节全部读入
  存储，再置 `ended=true` 与 `exit_code`；CI 轮询到 `ended=true` 且
  `next_cursor == retained_to` 即完成。
- `cursor` 为负或超过已采集末尾返回 `400`；未知作业/实例返回 `404`。
- `content` 以 UTF-8 替换解码为文本便于 `jq`/终端查看；需要字节级精确拼包时
  以 `next_cursor` 为字节游标并使用 `content_bytes`（测试套件即按原始字节
  逐页拼接校验）。

`/start` 请求体字段（全部可选；前 6 个为原有行为，后 5 个为日志演示/压测）：

```json
{
  "startup_delay": 2.0,          // 慢启动：绑定前睡眠秒数
  "fail_before_listen": false,   // 故意在监听前以非零码退出
  "ignore_sigterm": false,       // 忽略 SIGTERM（验证 SIGKILL 升级）
  "sigterm_grace": 0.0,          // 收到 SIGTERM 后逗留秒数
  "no_reuseaddr": false,         // 测试进程监听 socket 不设 SO_REUSEADDR
  "wait": true,                  // false 时立即返回 STARTING，配合 /wait 使用
  "wait_timeout": 30.0,
  "emit_lines": 0,               // 写 N 条编号 EMIT_LINE 行到 stderr
  "emit_bytes": 1600,            // 精确写 N 字节确定性 EMIT_CHUNK 载荷
  "emit_chunk_bytes": 200,       // 每次 write 的目标块大小（管道排空粒度）
  "emit_no_newline": false,      // true=不写换行分隔符（连续字节洪泛）
  "emit_delay": 0.2              // 每个块之后睡眠秒数（制造可轮询的流式输出）
}
```

典型 CI 序列：

```bash
JOB=$(curl -s -X POST $BASE/jobs/allocate)
PORT=$(echo "$JOB" | jq -r .port); JID=$(echo "$JOB" | jq -r .job_id)
# 1. 先把端口写进客户端配置；此时客户端可以提前试连（会被快速拒绝/丢弃）
# 2. 启动测试服务，仅当本次进程在领用端口应答且身份匹配才返回 READY
curl -s -X POST $BASE/jobs/$JID/start -H 'Content-Type: application/json' \
  -d '{"startup_delay": 2.0}'
# 3. 跑测试 ...
# 4. 归还：进程退出且端口重新占住后才确认
curl -s -X POST $BASE/jobs/$JID/release
```

## 关键设计与需求对应

1. **端口领到即实际占住**：服务启动时为端口段每个端口创建 `bind + listen`
   的持有者 socket；`allocate` 时才关闭该持有者并把端口交给作业，端口仍标记
   leased，其他作业拿不到。Linux 上两个监听 socket 即使都带 `SO_REUSEADDR`
   也不能同端口共存（已实测），占用保证不被削弱。
2. **启动失败后原端口重试**：FAILED 不回收端口，对同一 `job_id` 再次
   `start` 即在原端口启动新实例；每次启动生成新的 `instance_id`。
3. **客户端可提前试连**：ALLOCATED/STARTING 期间端口上没有监听者，连接被
   拒绝；端口空闲持有时由持有者接受并立刻丢弃，避免客户端挂死。
4. **就绪确认带身份核对**：监督协程轮询 `GET /health`，只有 HTTP 200 且响应体
   `job_id` 与 `instance_id` 同时匹配**本次 start 的实例**才置 READY；来自
   其他进程的应答一律忽略。
5. **慢启动不阻塞其他作业**：轮询在独立 asyncio 任务中进行，端口池与作业
   互不影响；一个作业慢启动时其他作业照常领用空闲端口（已并发实测）。
6. **归还受理后迟到应答无效**：`release` 第一步就把状态切到 RELEASING 并
   取消监督任务；所有 READY 写入都有状态守卫（仅 STARTING 且实例匹配才生效）。
   已实测：对 8 秒慢启动作业启动后立刻归还，9 秒后作业仍为 RELEASED。
7. **等旧进程退出、端口可重新绑定后才确认归还**：先 SIGTERM（宽限后
   SIGKILL 升级）回收进程组，再循环重新 `bind+listen` 探测；成功（新持有者
   重新占住端口）后才置 RELEASED。`SO_REUSEADDR` 让探测无需等待健康检查
   残留连接的 TIME_WAIT（约 60 秒），但仍会被存活监听者以 EADDRINUSE 拒绝。
8. **字节游标取代“每次返回同一段尾部”**：`app/log_store.py` 为每个
   `(job_id, instance_id)` 维护逻辑字节流（`base`=仍保留首字节偏移、
   `end`=已采集末尾）。CI 凭三元组与 `cursor` 取页，响应给出 `content`、
   `next_cursor` 与 `lost`；三者在同一把锁的一次快照中算出，杜绝跨时点撕裂。
   `GET /jobs/{id}` 的 `worker_stderr_tail` 改为从**当前实例仍保留的字节**
   按字节窗口切出的最新行，不再是与游标无关的固定 20 行内存列表。
9. **全实例共享上限 + 全局最早字节 FIFO 淘汰**：存储维护一条跨实例的采集段
   FIFO；追加使总量超过 `LOG_TOTAL_MAX_BYTES` 时，从全局最旧段的前缀按
   字节粒度裁剪（可部分裁剪），因此总量精确收敛到上限，且淘汰顺序就是
   “最早采集的字节先淘汰”。实例元数据（含 `ended`/`exit_code`/偏移）不随
   字节删除，旧实例在服务生命周期内始终可按原号查询。
10. **不换行也排空、慢读不拖累监督**：每个实例一个独立采集协程，用
    `StreamReader.read(64KiB)` 块读而非 `readline()`——只要管道有字节就返回，
    连续无换行写入不会卡住读取、也不会让子进程阻塞在管道满。采集与 CI 的
    HTTP 读取完全解耦（读接口只切内存），因此 CI 轮询快慢既不影响管道排空，
    也不影响就绪判定与端口归还。`release` 只取消监督任务、**不取消采集任务**，
    并在杀进程后给采集一个有界等待（`LOG_DRAIN_TIMEOUT`，超时也不取消它）。
11. **退出后读完残余再标记结束**：采集循环只在收到 EOF（`b""`）时结束，而
    EOF 之前的 `read` 会先把管道缓冲的剩余字节全部返回；随后 `proc.wait()`
    并 `finish(ended=true, exit_code=...)`。CI 可据此区分“还在写”与“已结束、
    末尾已齐”，在进程退出后仍能用旧游标续读最后一段。

## 实测结果

`python3 tests/test_integration.py`（自启本地 uvicorn，标准库零第三方测试
依赖；本机 Python 3.11 + 临时安装的 fastapi/uvicorn），当前 **99 项检查
全部通过、0 失败**（基线 43 项全部保留通过，新增 56 项日志相关检查），覆盖：

- 原有全部套件：启动即全部端口真实占用；领用端口互异；池耗尽返回 503；
  提前试连被拒绝；慢启动不阻塞其他作业；身份核对；强制失败 502 与同端口
  重试；SIGKILL 升级与宽限回收；归还/重领/幂等/404；迟到 READY 防护；
  套接字绑定语义。
- 游标 HTTP 套件（30 项，另在 `LOG_TOTAL_MAX_BYTES=6144` 的 4 端口服务上
  单独跑过 `log_http_suite`，同样 30/30 通过）：流式轮询游标单调推进且能
  观察到 `ended=false`；退出后终页 `ended=true/exit_code=2`；6 个分块标记
  全部可经游标取回；别名路由与默认当前实例；未知实例/作业 404、负游标 400；
  重试后**旧实例**日志仍可查、作业 tail 只含**新实例**；归还后原实例与当前
  实例日志均可查且最终 `ended`；4 KiB 不换行洪泛下 READY 与归还正常。
- 存储单元套件：页长限制与逐页精确重组；3 实例 ×4096 字节在 6144 共享
  上限下的精确淘汰（最早实例全失 `lost=[0,4160)`、中间实例丢前缀
  `[0,2176)` 留 1984 字节、最新实例全留）；陈旧游标落在丢失区间时从保留
  边界续读且 `content/next_cursor` 与首页一致；越界游标/未知实例报错；
  `finish` 标记；超大单行的 tail 窗口有界。
- 真实 worker + 管理器套件：10000 字节带延时分块流按 4096 页长逐页拼接，
  前 10000 字节与 worker 实际写出的确定性载荷**逐字节相同**，并含退出前
  失败标记与 `exit_code=2`；重试/归还后旧实例流完整可查、作业 tail/摘要
  跟踪当前实例；**200000 字节不换行**洪泛（超过 64 KiB 管道容量）仍使 worker
  准时 READY，且 200000 字节被逐页精确排空（若采集不及时 worker 会阻塞在
  写管道、无法 bind，测试会超时失败）；随后归还耗时 <10s；独立 2048 字节
  小上限管理器中两个实例共享预算、最早实例被淘汰。

`scripts/log-cursor-demo.sh` 在本机以与 `docker-compose.yml` 完全相同的环境
（`LOG_TOTAL_MAX_BYTES=6144`、`PORT_RANGE=19000-19003` 等）启动 uvicorn 后
端到端跑通（退出码 0），实测关键输出：

- 场景 A：8×200B 带 0.2s 间隔的失败 worker，轮询游标
  `0→400→800→1200→1600→1664`，末页 `ended=true exit_code=2`；退出后用
  `limit=250` 链式翻页 7 页拼回 **1664 字节、8 个 EMIT_CHUNK 标记**。
- 场景 B：3 个实例各写 4096 载荷（+退出行共 4160 字节），共享上限 6144：
  `first` 保留区间 `[4160,4160)`（全淘汰，`lost.bytes=4160`）、`middle`
  保留 `[2176,4160)`（丢 2176）、`newest` 保留 `[0,4160)`（无丢失，8 标记）；
  `/logs/config` 显示 `total_retained_bytes=6144`；对 middle 用 `cursor=100`
  读到 `lost={start:100,end:2176}` 且返回后缀/下一游标与 `cursor=0` 页完全
  相同；已归还的场景 A 作业仍可用原实例号查询（此刻其字节已被后续压力淘汰，
  丢失区间一致、`ended=true`）。
- 场景 C：4096 字节不换行块在 bind 前写完，`/start` 0.12s 返回 READY，
  日志游标末尾 4257（含 LISTENING/健康检查行）、4 个标记；`release` 0.01s
  返回 RELEASED。脚本结束时 5 个作业全部 RELEASED、4 个端口恢复 free。

`scripts/api-examples.sh` 升级后在同一小上限服务上仍全流程通过（慢启动、
502、同端口重试、双作业归还、端口池复原）。两份 compose YAML 已用 PyYAML
解析通过。

> 本开发环境**没有安装 Docker / docker compose**（也无守护套接字与 root
> 权限），因此未能在此实际执行 `docker compose build/up`；Dockerfile
> （python:3.11-slim + curl/jq + 依赖安装 + 拷贝 app/scripts/tests）与两份
> compose 文件已做静态与 YAML 校验，所有应用行为均在本机 Python 3.11 以
> 与 compose 相同的环境变量实测。在有 Docker 的环境按“快速开始”执行即可
> 复现上述演示。

## 待完成 / 已知限制

- 作业状态、端口占用与日志存储均为单进程内存态：uvicorn 必须单 worker 运行；
  服务重启后状态与日志丢失（重启时会尽力回收仍存活的子进程）。多实例/持久化
  需要引入外部状态存储与日志后端。
- 日志字节有共享上限（默认 256 KiB，compose 演示值 6 KiB）；被淘汰字节只通过
  `lost` 区间告知 CI，不做磁盘落盘或外部采集对接。实例元数据随作业数增长
  （每条很小），超长生命周期可再加上实例记录数上限或 TTL。
- `content` 字段按 UTF-8 替换解码；若在多字节字符中间切页，边界处可能出现
  替换字符。字节级精确消费请以游标/`content_bytes` 拼原始页（测试与管理器
  内部即如此）。
- 未内置鉴权，默认只监听宿主回环；跨网络暴露控制面前需自行加认证。
- 测试进程通过 `sys.executable -I app/test_worker.py` 拉起，要求容器内 Python
  可用（镜像已满足）；若要换成任意二进制服务，可在 `StartSpec` 中扩展命令模板，
  日志采集层与命令解耦，可直接复用。
- 未提供 Prometheus 指标与结构化日志接入（控制面自身输出仍为可读行日志；
  worker stderr 已结构化进游标存储）。
