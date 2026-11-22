# Kubernetes 本地 PV 整批调度演练（FastAPI）

模拟 MPI 作业 **一批 Pod 同时启动** 的调度过程。每个 Pod 提交 CPU 需求和一个
PVC 的容量申请，调度器必须为整批 Pod 同时找到合法的节点与本地 PV；找不到则
整批失败、不占任何资源。

## 调度约束

1. **本地 PV 节点亲和**：每块盘注明所在节点，只能被该节点上的 Pod 使用；
2. **容量约束**：PV 容量必须 ≥ PVC 申请容量，一块盘只分给一个 Pod；
3. **CPU 不超用**：节点已预留 CPU + 本批分配量 ≤ 节点总量；
4. **整批事务**：一批 1～8 个 Pod 要么全部一次性预留成功，要么完全不预留；
5. **并发安全**：两批并发提交时，先提交的批次先占资源；后到的批次基于最新
   余量重新搜索，只要还存在别的合法排法就同样成功；
6. **排程期间可查询**：调度搜索在锁外基于快照进行，`GET /api/remaining`
   始终返回已生效余量，不会被长时间搜索阻塞。

## 目录结构

```
app/
  main.py        FastAPI 路由（/docs 交互文档；/docs/node-update 独立入口）
  models.py      Pydantic 请求/响应模型与校验
  scheduler.py   纯函数回溯搜索（MRV + best-fit），不触碰全局状态
  store.py       线程安全存储：快照 + 按资源复核提交 + 单节点清单更新
  node_update.py 单节点更新校验（CPU 覆盖、绑定盘保留、盘名全局唯一）
  inventory.py   清单文件加载（路径由环境变量 SCHED_INVENTORY 指定）
data/inventory.json   可替换清单：节点空闲 CPU 与本地 PV（节点+容量）
tests/           39 个自测（算法、API、并发改排、单节点清单更新）
scripts/smoke.py 对真实 HTTP 服务的端到端冒烟脚本
Dockerfile / docker-compose.yml / requirements.txt
```

## docker compose 启动

```bash
docker compose up --build
# 打开 http://localhost:8000/docs （根路径 / 会自动跳转）
# 值班员节点清单更新独立入口：http://localhost:8000/docs/node-update
```

清单通过卷挂载到容器内 `./data/inventory.json`。改文件后重启容器生效；
也可以不重启，直接调用 `POST /api/inventory` 热替换（会清空已有预留）。

## 值班员单节点清单更新（/docs 独立入口）

给节点加 CPU 或撤掉空闲盘时，用 **`/docs/node-update`** 独立入口操作：
下拉框选择一个现有节点 → 先 GET 该节点当前完整清单 → PUT 提交新的 CPU
总量与该节点**完整**的本地 PV 清单。

```bash
# 取某节点当前清单（含已绑定盘，可作为 PUT 的底稿）
GET  /api/nodes/node-1/inventory

# 提交新的 CPU 总量 + 该节点完整 PV 清单
PUT  /api/nodes/node-1/inventory
{
  "cpu_total": 12,
  "pvs": [
    { "name": "pv-n1-small-a", "capacity": 20 },
    { "name": "pv-n1-large",   "capacity": 200 },
    { "name": "pv-n1-new",     "capacity": 100 }
  ]
}
```

规则：

- 只改这一个节点；其它节点及全部**已生效预留**保持不变，作业继续使用原节点和原盘；
- `cpu_total` 必须覆盖该节点已预留的 CPU；
- `pvs` 是该节点完整清单：**每一块已绑定的盘都必须保留**，新容量不得小于
  绑定 Pod 的原 PVC；未绑定的盘可以撤掉、容量可调；
- 盘名须**全局唯一**（不得与其它节点的盘重名）；
- 接受或拒绝都以**当时已生效的占用**为准，冲突返回 **409**，`conflicts`
  逐项指出**批次与资源**（`resource` 为 `cpu` 或 `pv:<name>`），且原清单不变；
- 更新成功后，在途/新提交的排程按新清单搜索；其它节点的预留与释放照常进行，
  仅使用其它节点且落点可用的批次不会因该节点连续更新而失败；
- 旧批次仍可按原 `batch_id` 释放（`POST /api/reservations/release/{batch_id}`）。

## 本地直接运行（无 Docker 时）

```bash
python -m venv .venv
.venv/bin/pip install -r requirements.txt
.venv/bin/uvicorn app.main:app --reload --port 8000
```

## 清单格式（data/inventory.json）

```json
{
  "nodes": [
    { "name": "node-1", "cpu_total": 8 }
  ],
  "pvs": [
    { "name": "pv-n1-large", "node": "node-1", "capacity": 200 }
  ]
}
```

- `nodes[].cpu_total`：节点可分配 CPU（核数）；
- `pvs[].node`：盘所在节点（必须引用已存在的节点，否则 422）；
- `pvs[].capacity`：盘容量（GiB）。

## 主要接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/api/schedule` | 提交一批 1～8 个 Pod；成功 200 返回每个 Pod 的节点和 PV，排不下 409 且不占资源 |
| GET  | `/api/remaining` | 查询已生效的节点 CPU 余量与每块 PV 的占用/绑定情况 |
| GET  | `/api/inventory` | 查看当前清单 |
| POST | `/api/inventory` | 整体替换清单（校验重名、PV 节点引用），清空预留 |
| GET  | `/api/nodes/{node}/inventory` | 查看某节点当前完整 PV 清单（含绑定），作为更新底稿 |
| PUT  | `/api/nodes/{node}/inventory` | 更新单个现有节点的 CPU 总量 + 该节点完整 PV 清单；冲突 409 并指出批次和资源；节点不存在 404；请求非法 422 |
| GET  | `/api/reservations` | 查看全部已生效批次 |
| POST | `/api/reservations/release/{batch_id}` | 释放某批，归还 CPU 与盘 |
| POST | `/api/reset` | 清空全部预留，恢复清单初始余量 |

### /docs 提交示例

```json
{
  "pods": [
    { "id": "mpi-0", "cpu": 4, "pvc_capacity": 20 },
    { "id": "mpi-1", "cpu": 4, "pvc_capacity": 200 }
  ]
}
```

成功响应（每个 Pod 的节点和 PV）：

```json
{
  "scheduled": true,
  "batch_id": "batch-ab12...",
  "placements": [
    { "pod_id": "mpi-0", "node": "node-1", "pv": "pv-n1-small-a", "cpu": 4.0, "pvc_capacity": 20.0 },
    { "pod_id": "mpi-1", "node": "node-1", "pv": "pv-n1-large",     "cpu": 4.0, "pvc_capacity": 200.0 }
  ]
}
```

## 并发实现要点

- `store.snapshot()` 在锁内复制当前余量与版本号；
- 回溯搜索（`scheduler.schedule`）是纯函数，在 `asyncio.to_thread`
  线程中、锁外运行，不阻塞事件循环和余量查询；
- `store._commit()` 在锁内按**具体资源**复核后一次性扣减 CPU、绑定 PV：
  只要目标盘仍属于目标节点且空闲、目标节点 CPU 仍够就允许提交。因此
  其它节点的清单更新、并发预留/释放不会误伤落在可用资源上的批次；
  目标资源真的变了（盘被撤、CPU 下调、被抢走）才触发重排（最多 5 次），
  从而"更新成功后，在途排程按新清单提交"；
- 单节点更新先在锁外基于快照预核对（核对期间余量查询与其它节点写入不被
  阻塞），再在锁内以**当时已生效的占用**做最终决定，冲突时不做任何写入；
- 搜索失败时不写入任何状态，保证"排不下就不占资源"。

## 自测

```bash
.venv/bin/python -m pytest tests/ -v          # 39 个用例
.venv/bin/python -I scripts/smoke.py          # 需先启动 uvicorn
```

覆盖：容量不足、CPU 超用、一 Pod 一盘、PV 节点亲和、8 Pod 上限、
大小盘混排（小 PVC 不抢大盘）、两批并发改排、并发抢同一资源时一胜一败且
败者无残留、排程中并发查询余量、清单替换校验、批次释放；以及单节点清单
更新的全部规则：加 CPU、撤空闲盘、保留已绑定盘、容量不低于原 PVC、盘名
全局唯一、409 冲突指出批次与资源且原清单不变、旧批次按原编号释放、
更新期间其它节点可继续预留/释放、在途排程按新清单提交。
