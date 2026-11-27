# NUMA 整核 + 本地内存预留 API

低延迟容器启动前，值班员在 NUMA 主机上一次性预留**整物理核（其全部逻辑线程
一并独占）**和**同一 NUMA 节点上的内存**。基于 **FastAPI + SQLite**，支持每批
最多 8 个容器的**原子整批预留**、并发争抢下按生效余量裁决、**按预留单释放**，
以及值班员轮询整机余量时**按节点复用缓存、只对占用变化的节点重算**。

---

## 1. 需求落实对照

| 需求 | 实现 |
| --- | --- |
| FastAPI + SQLite | `app/main.py`（FastAPI）、`app/service.py`（sqlite3，WAL） |
| 启动载入最多 4 个 NUMA 节点的内存容量与每物理核逻辑 CPU 列表 | `app/topology.py`；默认读 `topology/topology.json`，也支持 `TOPOLOGY_SOURCE=sysfs` 直读 `/sys`；加载时强校验，节点 >4 直接启动失败 |
| 每批最多 8 个容器，逐个填核数和内存 | `BatchReservationRequest`：`containers` 长度 1..8，每项 `cores>=1`、`memory_mb>=1`；超限返回 422 |
| 整核与内存来自同一节点 | 分配器 `app/allocator.py` 以节点为单位同时核算空闲整核数与空闲内存；可传 `node_id` 硬钉节点，不传则调度 |
| 整核所有线程一并独占 | 分配以物理核为粒度，响应返回该核全部兄弟线程；`occupied_cores.core_pk PRIMARY KEY` 在 DB 层保证一个物理核不可能被两单占用 |
| 已有预留不搬动 | 只从当前“未占用核 + 剩余内存”快照中分配，绝不迁移/合并既有预留 |
| 并发申请/释放按生效时余量判断 | 进程内 `threading.Lock` 串行化 + 事务内 `BEGIN IMMEDIATE` **重新读取有效余量**后再规划落库 |
| 放得下就一次预留整批 | ≤8 容器 × ≤4 节点用回溯搜索求解放置（最多 4^8 叶），存在可行解必找到；一个事务提交全部行 |
| 放不下整批拒绝、占用照旧 | 规划失败抛 `AllocationError -> 409`，事务 `ROLLBACK`，不写 batch/reservation；测试断言容量视图逐字节不变 |
| 返回各容器 CPU 列表和内存节点 | 每容器返回 `node_id`、`logical_cpus`（排序扁平列表）、`cpuset`（如 `0-1,16-17`）、`physical_cores` 明细 |
| 支持按单释放 | `POST /reservations/{id}/release`（或 `DELETE /reservations/{id}`）；幂等；另送 `POST /batches/{id}/release` |
| **轮询复用未变化节点的余量** | `app/capacity_cache.py`：按节点缓存 `/capacity` 各节点余量，条目带提交版本号；`GET /capacity` 与别名 `/nodes` 只对缓存缺失的节点重算 |
| **开单/按单释放/整批释放只让占用变化的节点重算** | 变更事务 **COMMIT 前**按节点失效（`service._note_committed_mutation`），未触碰节点的缓存条目原样保留 |
| **拒单、重复释放后继续复用原结果** | 拒单（409）与重复释放（`changed=false`）没有提交任何变更：版本号不动、缓存条目全量保留，重算计数为 0 |
| **响应内各节点数值来自同一个已提交状态** | 每次轮询开启一个 WAL 读事务钉住一致快照，先读 `state_meta.version`，再在该快照内补齐缺失节点；缓存条目按版本判定对该快照有效 |
| **组装响应时不阻塞开单/释放；入账后发起的查询看到新余量** | 读路径不取写锁（WAL 读写不互斥）；失效先于提交对外可见；过期快照的回填被版本守卫拒绝，晚完成的旧查询不会把缓存写回旧值 |
| **旧 SQLite 数据卷启动后按有效预留恢复余量** | 启动时缓存为空，首次轮询从库中 `active` 预留重算全部节点（即恢复后的余量）；`state_meta` 表 `IF NOT EXISTS` 建表，旧卷自动迁移、版本号持久化 |
| **可重复计数核对哪些节点重算** | `GET /capacity/cache-stats` 暴露每节点累计重算次数；`tests/test_capacity_cache.py` 与 `demo/demo.py` 步骤 5 逐步断言计数差分 |
| Docker Compose 启动 | `Dockerfile` + `docker-compose.yml`（`api` 服务 + `demo` profile 服务 + 命名卷） |
| API 请求演示整批预留与并发争抢 | `demo/demo.py`（零三方依赖，35 项自检断言）、`demo/curl_examples.sh` |

---

## 2. 目录结构

```
.
├── app/
│   ├── main.py          # FastAPI 工厂、路由、错误码映射
│   ├── schemas.py       # pydantic 模型与字段别名/灵活请求体归一化
│   ├── service.py       # SQLite schema、事务、并发控制、容量读路径
│   ├── capacity_cache.py# 按节点、带提交版本的余量缓存 + 重算计数
│   ├── allocator.py     # 纯函数：整批放置的回溯求解
│   ├── topology.py      # 拓扑模型/校验/JSON 与 sysfs 加载
│   └── config.py        # 环境变量配置
├── topology/topology.json   # 随包演示拓扑：2 节点 × 8 物理核 × 2 线程 / 32GiB
├── demo/
│   ├── demo.py              # 端到端演示 + 并发争抢 + 缓存计数核对（35 项断言）
│   └── curl_examples.sh     # curl 手工请求演示（含 cache-stats 计数段）
├── docs/sample_run.txt      # 一次真实演示运行的完整输出存档
├── tests/                   # 45 个 pytest 用例（含真实 uvicorn HTTP 并发）
├── Dockerfile
├── docker-compose.yml
└── requirements*.txt
```

---

## 3. 数据模型与并发正确性

SQLite 表（启动自动建表，数据落在 `/data/numa.db` 命名卷）：

- `nodes(node_id PK, memory_total_mb)`
- `cores(core_pk PK AUTOINCREMENT, node_id FK, physical_core_id, logical_cpus JSON)`，
  `UNIQUE(node_id, physical_core_id)`
- `batches(batch_id PK, created_at)`
- `reservations(reservation_id PK, batch_id FK, node_id, cores, memory_mb, status[active|released], ...)`
- `reservation_cores(...)`：成交时物理核/逻辑 CPU 的**不可变快照**
- `occupied_cores(core_pk PK, reservation_id FK)`：**当前占用权威表**，主键即整核互斥的最后防线
- `state_meta(id=1, version)`：**已提交状态版本号**，每个真正落库的变更事务内 +1

一次预留的临界区（`app/service.py` `create_batch`）：

```
with self._write_lock:
    conn.execute("BEGIN IMMEDIATE")      # 取 SQLite 写锁
    snapshot = self._free_snapshot(conn) # 在写事务内重读有效余量
    assignments = plan_batch(req, snapshot)  # 整批回溯求解，失败 -> 409 + ROLLBACK
    INSERT batches / reservations / reservation_cores / occupied_cores
    cache.invalidate(本批落单的节点)       # COMMIT 前：版本 +1、按节点失效
    UPDATE state_meta SET version = ...   # 与失效同值、同事务持久化
    conn.execute("COMMIT")
```

因此：

1. 同进程内“读余量→规划→提交”被锁串行化，裁决依据都是各操作生效瞬间的已提交状态；
2. `BEGIN IMMEDIATE` + `busy_timeout=15s` 让多进程/多 worker 部署也会在写事务上排队，
   排队后同样基于最新余量重新规划；
3. 即便出现跨进程竞争，`occupied_cores.core_pk PRIMARY KEY` 会拒绝重复占核，
   捕获 `IntegrityError` 后整批回滚并返回 409；
4. 释放只做 `reservations.status='released'` + 删除对应 `occupied_cores` 行，
   内存余量由 `SUM(active.memory_mb)` 实时得出，不存在失同步计数器。

> Compose 固定 `--workers 1`，与进程锁模型匹配；DB 约束仍保证误开多 worker 时不超卖核。

### 3.1 容量读路径：按节点缓存 + 提交版本（单进程部署）

`GET /capacity`（及别名 `/nodes`）是值班员高频轮询的接口。固定拓扑、单进程下，
每个节点的余量视图（空闲整核/逻辑 CPU、剩余内存、有效单数）只在**该节点占用实际
变化**时才会改变，因此按节点缓存、按提交版本判定有效性：

- **版本**：`state_meta.version` 随每个真正提交的变更（开单、按单/整批释放）在
  **同一事务内** +1；拒单、重复释放不产生提交变更，版本不动。
- **失效**：变更事务在 COMMIT **之前**先失效“占用实际变化的节点”的缓存条目。
  因为失效先于新状态对外可见，缓存里存在的条目对最新已提交状态必然有效；
  未触碰的节点条目继续复用——这就是“只让变化的节点重算”。
- **读一致性**：每次轮询开一个 WAL 读事务钉住快照，先读快照版本 `v`，
  再逐节点查缓存：`valid_from <= v` 的条目与该快照等价（其间任何触碰该节点的
  变更都会先删掉它），缺失节点在该快照内重算。响应里所有数字因此来自
  **同一个已提交状态**；读路径不取写锁，组装响应时开单/释放照常进行。
- **回填守卫**：重算结果仅当“快照版本 == 当前版本”时才写回缓存。先发起、
  晚完成的旧查询不会把旧值写回缓存；入账之后发起的查询读到的快照版本
  必然 >= 入账版本，必定看到新余量。
- **可核对**：每次重算都计入按节点计数器，`GET /capacity/cache-stats` 返回
  `state_version`、`cache_hits`、`recompute_counts{节点:次数}`、`cached_nodes`，
  测试与 demo 用计数差分重复核对“哪些节点重算了”。
- **启动恢复**：缓存是进程内的，启动即空；首次轮询从 SQLite 的 `active` 预留
  重算全部节点——旧数据卷的余量由此恢复，版本号从 `state_meta` 持久化值继续。

---

## 4. 用 Docker Compose 启动

```bash
docker compose up -d --build api
curl http://127.0.0.1:8000/health
# {"status":"ok"}

# 一键端到端演示（整批预留 + 并发争抢 + 按单释放 + 缓存计数核对，35 项断言）
docker compose --profile demo run --rm demo

# 或在宿主机直接跑（仅需 python3 标准库）
python3 demo/demo.py --base-url http://127.0.0.1:8000

# curl 版本
bash demo/curl_examples.sh http://127.0.0.1:8000

# 交互式 OpenAPI 文档
open http://127.0.0.1:8000/docs
```

数据持久化在命名卷 `numa-data`。重置：`docker compose down -v`。

### 使用真实主机拓扑（可选）

默认使用随包的确定性拓扑文件。要在真实 NUMA 主机上直读 sysfs：

```yaml
# docker-compose.yml 的 api.environment / volumes 中：
TOPOLOGY_SOURCE: sysfs
volumes:
  - /sys:/sys:ro
```

（`TOPOLOGY_SOURCE=auto` 表示有 `TOPOLOGY_FILE` 用文件，否则探测 sysfs。）

---

## 5. API 与请求示例

| 方法/路径 | 说明 |
| --- | --- |
| `GET /health` | 健康检查（含 DB `SELECT 1`） |
| `GET /topology` | 启动载入的节点/物理核/逻辑 CPU 拓扑 |
| `GET /capacity`（别名 `/nodes`） | 每节点总/余内存、总/闲整核与逻辑 CPU、空闲核 ID 与 CPU 列表、有效预留数；按节点缓存，JSON 格式不变 |
| `GET /capacity/cache-stats` | 缓存诊断：`state_version`、`cache_hits`、每节点 `recompute_counts`、`cached_nodes` |
| `POST /reservations/batch` | **主接口**：整批预留，body `{"containers":[...]}`，201/409/422 |
| `POST /reservations` | 兼容别名：同样收 `{"containers":[...]}`，也收裸数组或单个容器对象 |
| `GET /reservations?status=active\|released\|all` | 预留单列表 |
| `GET /reservations/{id}` | 单预留详情（含 cpuset、物理核明细） |
| `POST /reservations/{id}/release` | **按单释放**（重复释放 200 且 `changed=false`） |
| `DELETE /reservations/{id}` | 同上的 REST 别名 |
| `GET /batches/{id}` / `POST /batches/{id}/release` | 整批查询 / 整批释放（附加能力） |

字段兼容：核数接受 `cores`（另兼容 `core_count/num_cores/cpu_cores`）；
内存接受 `memory_mb`（另兼容 `mem_mb/memory`，或 `memory_gb` 按 1024 换算）；
节点接受 `node_id`（另兼容 `node/numa_node`）。

### 整批预留示例

```bash
curl -sS -X POST http://127.0.0.1:8000/reservations/batch \
  -H 'Content-Type: application/json' \
  -d '{
    "containers": [
      {"name": "low-latency-web", "cores": 2, "memory_mb": 4096,  "node_id": 0},
      {"name": "in-memory-db",    "cores": 4, "memory_mb": 16384, "node_id": 1},
      {"name": "cache-sidecar",   "cores": 1, "memory_mb": 2048,  "node_id": 0}
    ]
  }'
```

返回（节选）：

```json
{
  "batch_id": "batch_904698841a02",
  "status": "reserved",
  "container_count": 3,
  "containers": [
    {"container_name": "low-latency-web", "node_id": 0, "cores": 2,
     "memory_mb": 4096, "logical_cpus": [0, 1, 16, 17], "cpuset": "0-1,16-17"},
    {"container_name": "in-memory-db", "node_id": 1, "cores": 4,
     "memory_mb": 16384, "logical_cpus": [8,9,10,11,24,25,26,27],
     "cpuset": "8-11,24-27"}
  ]
}
```

放不下时（整批无任何写入）：

```json
HTTP/1.1 409 Conflict
{"detail": {"error": "insufficient_capacity",
            "message": "insufficient NUMA-local capacity for the whole batch; ...",
            "node_margin_at_attempt": [ ... 各节点当时余量 ... ]}}
```

### 并发争抢（演示脚本的真实模型）

开场批次后 node0 剩 5 整核。用 `threading.Barrier` 让 5 个客户端**同时**各提交
一个“2 容器 × 每容器 1 核”的批次（每批需 2 整核）：算术上恰好 2 批成功、3 批 409：

```
目标 node=0: 空闲整核=5, 空闲内存=26624MB
每个并发批次需要 2 整核 + 4096MB；预计恰好 2 个批次成功、3 个失败
并发结果: 201 x 2, 409 x 3, 其他 x 0
  WIN  batch_c1acd9a08333 cpusets=['5,21', '6,22']
  WIN  batch_b04b4bfacb91 cpusets=['3,19', '4,20']
  LOSE HTTP 409 insufficient_capacity ×3
```

### 轮询缓存计数核对（演示步骤 5 的真实输出）

`demo/demo.py` 步骤 5 用 `/capacity/cache-stats` 的计数差分逐步核对：
连续两次轮询零重算 → 跨节点开单后恰好两个落单节点各重算 1 次 →
单节点开单只重算该节点 → 拒单零重算 → 按单释放只重算该单节点 →
重复释放零重算 → 整批释放恰好两个节点各重算 1 次：

```
  [PASS] 轮询未变化的节点：零重算（全部复用缓存） -- delta={'0': 0, '1': 0}
  [PASS] 跨节点开单：恰好两个落单节点各重算 1 次 -- delta={'0': 1, '1': 1}
  [PASS] 单节点开单：只有 node0 重算 -- delta={'0': 1, '1': 0}
  [PASS] 拒单后：零重算，继续复用原结果 -- delta={'0': 0, '1': 0}
  [PASS] 按单释放：只有 node0 重算 -- delta={'0': 1, '1': 0}
  [PASS] 重复释放后：零重算，继续复用原结果 -- delta={'0': 0, '1': 0}
  [PASS] 整批释放：恰好两个节点各重算 1 次 -- delta={'0': 1, '1': 1}
```

---

## 6. 本地开发与自测

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements-dev.txt

pytest -q                 # 45 passed
uvicorn app.main:app --reload
python3 demo/demo.py
```

测试覆盖：

- 拓扑：>4 节点拒绝、逻辑 CPU 重复归属拒绝、sysfs 伪目录树解析、发行 JSON 合法；
- 分配器：低节点填满/溢出、跨节点回溯反例（贪心会失败而 DFS 成功）、超 8 拒绝；
- API：成功返回 CPU/cpuset、整核兄弟齐全、两单 CPU 不相交、8 容器上限、422 校验、
  核不足/内存合计不足/同节点约束的整批 409 且容量不变、按单释放与幂等、404、
  batch 查询/释放、**重启进程后 SQLite 状态仍在**、灵活请求体与字段别名；
- 容量缓存：首次轮询全节点重算后复用、`/nodes` 别名共享缓存、开单/按单释放/
  整批释放只失效落点节点、拒单与重复释放零重算、响应各字段来自同一已提交状态、
  过期快照回填被拒绝（旧查询晚完成不污染缓存）、入账后发起的查询看到新余量、
  并发轮询+开单压力下响应恒自洽、**旧数据卷重启后按活动预留恢复余量且版本号
  连续**、缓存单元语义（lookup/store/invalidate/stats）；
- 并发：16 线程抢 4 核恰好 4 胜 12 败；10 线程抢 2 核批次恰好 2 胜 8 败且败者无
  batch/reservation 落库；8 线程 2 秒“申请+随机释放”压力后 DB 不变量成立
  （`occupied_cores` 数 = active 单核数总和、活动单逻辑 CPU 全局不重叠、节点内存不超卖）；
  以及对**真实 uvicorn 临时端口**发起 8 个 HTTP 并发请求，恰好 4×201 / 4×409。

---

## 7. 实际验证结果（交付时执行）

环境：Linux sandbox，Python 3.11.2；依赖经 get-pip 引导后按
`requirements-dev.txt` 安装（fastapi 0.165.0、uvicorn 0.54.0、pydantic 2.14.4、
pytest 9.2.0、httpx 0.29.0）。

1. `pytest tests/ -q` → **45 passed**（基线 30 + 新增缓存 15）。
2. 用发行拓扑在 `127.0.0.1:18093` 实起 uvicorn（单 worker），
   `python3 demo/demo.py` → **35 项断言全部 PASS，退出码 0**；完整输出存于
   `docs/sample_run.txt`。同一 SQLite 库**重复运行演示**：先识别并释放上轮
   demo-* 单，随后 35 项再次全过。
3. `bash demo/curl_examples.sh` 实跑：清场后跨节点开单 201，`cache-stats`
   计数显示 node0/node1 各 +1；按单释放后仅 node0 +1；重复释放计数不变。
4. 重启恢复：`tests/test_capacity_cache.py::test_restart_restores_margins_from_active_reservations`
   在同一 SQLite 卷上先后建两个 app 实例（等价于进程重启），断言余量按
   `active` 预留恢复、`state_version` 连续、冷缓存首次轮询每节点恰重算 1 次。
   （本沙箱禁止信号，无法对运行中的 uvicorn 做真实 kill/restart，故该项以
   双实例用例覆盖同一代码路径。）
5. `docker-compose.yml` 通过 YAML 解析，服务为 `api` + `demo(profile)` + 命名卷；
   `requirements.txt` 干净安装并导入 `app.main:create_app` 成功。

## 8. 余项与已知限制（如实说明）

- **本沙箱没有 docker / compose 可执行文件与守护进程，因此 `docker compose up`
  未在此环境实际跑过**；已做的替代验证：Compose YAML 解析通过、按 Dockerfile 的
  pip 依赖在干净目录安装成功、并以等价启动命令 `uvicorn app.main:app --workers 1`
  完成全部接口与演示自测。首次在装有 Docker 的机器上构建时需联网拉取
  `python:3.11-slim` 与 PyPI 包。
- **余量缓存是进程内的，正确性依赖单进程部署**（Compose/Dockerfile 已固定
  `--workers 1`）。若强行开多 worker，各进程的缓存互不可见：别的进程提交的
  变更不会让本进程的条目失效，`/capacity` 可能短暂返回旧余量（DB 层不超卖核的
  保证仍然成立）。需要多 worker 时应去掉缓存或改用共享失效通道。
- 变更回滚时缓存已保守失效、进程内版本号可能短暂领先 `state_meta`，此时新
  重算结果暂不回填（读仍正常复用），下一次成功提交后自动对齐——属有意的
  保守设计，不影响正确性。
- `GET /capacity/cache-stats` 是诊断接口，用于核对重算行为；其字段不属于
  稳定 API 契约。`/capacity`、`/nodes` 的 JSON 格式与上一版完全一致。
- 默认 `topology/topology.json` 是**演示拓扑**（2×8 核），上线前应替换为真实
  `lscpu -e` / `numactl -H` 对应的数据，或改用 `TOPOLOGY_SOURCE=sysfs`。
- 拓扑设计为部署期静态：SQLite 中已按拓扑初始化核表；更换拓扑建议
  `docker compose down -v` 用新卷（或自行做迁移）。运行中热改拓扑未做迁移。
- 未实现鉴权/多租户/审计与 TLS；定位为受信内网值班 API。需要时应放在本地
  unix socket / mTLS 网关之后。
- 内存只做 MiB 整数记账，不校验大页（hugepages）、内核保留或 `MemFree` 瞬时值；
  它是“调度容量台账”，不是实际内存分配动作。CPU 也只返回 cpuset，不直接调用
  cgroup/cpuset 写入——与容器编排对接（device plugin / cpuset cgroup）属于下一步。
- 分配策略目前是“低节点优先 + 回溯找可行解”，不做 NUMA 距离/功耗/碎片化优化；
  对 ≤8×4 的规模穷举成本可忽略。
