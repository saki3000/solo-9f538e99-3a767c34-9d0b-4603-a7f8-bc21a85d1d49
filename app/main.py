"""FastAPI 入口：K8s 本地 PV + 节点 CPU 整批调度演练。

核心接口（/docs 可交互）：
  POST /api/schedule         提交一批 1..8 个 Pod，整批一起调度并一次性预留
  GET  /api/remaining        查询已生效余量（排程期间也可查）
  PUT  /api/nodes/{node}/inventory  单节点更新 CPU 总量与该节点完整 PV 清单
  GET  /api/nodes/{node}/inventory  查看某节点当前的完整 PV 清单
  POST /api/inventory        整体替换节点空闲 CPU 与本地 PV 清单
  GET  /api/inventory        查看当前清单
  GET  /api/reservations     查看所有已生效批次预留
  POST /api/reservations/release/{batch_id}  释放某批预留
  POST /api/reset            清空全部预留（回到清单初始余量）
"""
from __future__ import annotations

import asyncio
import copy
from contextlib import asynccontextmanager
from typing import Optional

from fastapi import FastAPI, HTTPException
from fastapi.openapi.docs import get_swagger_ui_html
from fastapi.openapi.utils import get_openapi
from fastapi.responses import JSONResponse, RedirectResponse

from .inventory import load_default_inventory
from .models import (
    BatchRequest,
    BatchScheduledResponse,
    Inventory,
    MAX_PODS_PER_BATCH,
    NodeInventoryUpdate,
    PodRequest,
    RemainingResponse,
    ReservationView,
    UnschedulableResponse,
)
from .node_update import NodeNotFound, NodeUpdateConflict, NodeUpdateInvalid
from .store import InventoryError, store


@asynccontextmanager
async def lifespan(app: FastAPI):
    # 启动即载入可替换清单（路径由 SCHED_INVENTORY 环境变量指定）
    msg = load_default_inventory()
    app.state.boot_message = msg
    yield


app = FastAPI(
    title="Kubernetes 本地 PV 整批调度演练",
    version="1.0.0",
    description=(
        "模拟 MPI 作业的一批 Pod **同时启动**的调度过程："
        "每个 Pod 给出 CPU 需求和一个 PVC 的容量，调度器必须为整批 Pod "
        "同时找到满足约束的节点与本地 PV，否则整批不占任何资源。\n\n"
        "约束：\n"
        "- 本地 PV 有节点亲和，只能给同节点的 Pod 使用；\n"
        "- 盘容量必须 ≥ PVC 申请，且一块盘只分给一个 Pod；\n"
        "- 节点 CPU 不超用；\n"
        f"- 每批至多 {MAX_PODS_PER_BATCH} 个 Pod；\n"
        "- 整批要么全部预留成功，要么完全不预留（事务语义）。"
    ),
    lifespan=lifespan,
)

# 在 /docs 顶部放一个指向「节点清单更新」独立入口的链接
app.openapi_schema = None


def _custom_openapi():
    if app.openapi_schema:
        return app.openapi_schema
    schema = get_openapi(
        title=app.title,
        version=app.version,
        description=app.description + (
            "\n\n---\n\n"
            "**值班员独立入口**：给节点加 CPU 或撤掉空闲盘，请使用 "
            "[节点清单更新页面](/docs/node-update)（只暴露单节点更新相关接口）。"
        ),
        routes=app.routes,
    )
    app.openapi_schema = schema
    return schema


app.openapi = _custom_openapi


@app.get("/", include_in_schema=False)
def root():
    return RedirectResponse(url="/docs")


NODE_UPDATE_DOC_PATHS = {
    "/api/nodes/{node_name}/inventory",
    "/api/remaining",
    "/api/reservations",
    "/api/reservations/release/{batch_id}",
}


@app.get(
    "/docs/node-update/openapi.json",
    include_in_schema=False,
)
def node_update_openapi():
    """仅包含单节点清单更新相关接口的子集 OpenAPI（供独立入口页使用）。

    路径参数 `node_name` 的取值会被限定为 *当前存在的节点*，Swagger UI 因此
    渲染成下拉框，实现"选一个现有节点"。
    """
    full = copy.deepcopy(app.openapi())
    nodes = [n["name"] for n in store.remaining()["nodes"]]
    path_item = full.get("paths", {}).get("/api/nodes/{node_name}/inventory", {})
    for method in ("get", "put"):
        for param in path_item.get(method, {}).get("parameters", []):
            if param.get("name") == "node_name":
                param["schema"] = {
                    "title": "节点",
                    "type": "string",
                    **({"enum": nodes} if nodes else {}),
                    "description": "选择现有节点；其完整 PV 清单见 GET 同一路径",
                }
    return JSONResponse(
        {
            "openapi": full["openapi"],
            "info": {
                "title": "节点清单更新 · 值班员入口",
                "version": app.version,
                "description": (
                    "值班员给节点加 CPU 或撤掉空闲盘时的独立入口。\n\n"
                    "操作顺序：先在下拉框选一个现有节点，GET 该路径取当前完整清单"
                    "（含已绑定盘），再 PUT 提交新的 CPU 总量与该节点完整的本地 PV 清单。\n\n"
                    f"当前节点：{', '.join(nodes) if nodes else '（无）'}\n\n"
                    "已预留的作业继续使用原节点与原盘；新提交（含在途排程）按新清单搜索。"
                ),
            },
            "tags": [t for t in full.get("tags", []) if t.get("name") == "节点清单"],
            "paths": {
                p: full["paths"][p]
                for p in NODE_UPDATE_DOC_PATHS
                if p in full["paths"]
            },
            "components": full.get("components", {}),
        }
    )


@app.get(
    "/docs/node-update",
    include_in_schema=False,
    summary="节点清单更新专用交互页（独立入口）",
)
def node_update_docs():
    """值班员的独立入口：只暴露单节点清单更新相关接口。

    选一个现有节点，提交新的 CPU 总量与该节点完整的本地 PV 清单。
    """
    return get_swagger_ui_html(
        openapi_url="/docs/node-update/openapi.json",
        title="节点清单更新 · 值班员入口",
        swagger_ui_parameters={
            "defaultModelsExpandDepth": -1,
            "docExpansion": "list",
            "operationsSorter": "alpha",
            "filter": True,
        },
    )


@app.get("/health", tags=["运维"])
def health():
    return {"status": "ok", "boot": getattr(app.state, "boot_message", "")}


# --------------------------------------------------------------------------- #
# 清单
# --------------------------------------------------------------------------- #
@app.get("/api/inventory", tags=["清单"], summary="查看当前节点与本地 PV 清单")
def get_inventory():
    rem = store.remaining()
    return {
        "nodes": rem["nodes"],
        "pvs": rem["pvs"],
    }


@app.post("/api/inventory", tags=["清单"], summary="替换节点空闲 CPU 与本地 PV 清单")
def replace_inventory(inv: Inventory):
    """整体替换清单（盘必须注明所在节点和容量），并清空已有预留。"""
    try:
        store.load_inventory(
            nodes=[n.model_dump() for n in inv.nodes],
            pvs=[p.model_dump() for p in inv.pvs],
        )
    except InventoryError as e:
        raise HTTPException(status_code=422, detail=str(e))
    return {"loaded": True, "nodes": len(inv.nodes), "pvs": len(inv.pvs)}


@app.get(
    "/api/nodes/{node_name}/inventory",
    tags=["节点清单"],
    summary="查看某节点当前的完整本地 PV 清单",
)
def get_node_inventory(node_name: str):
    """返回该节点当前生效的 CPU 总量与全部本地 PV（含绑定信息）。

    值班员可据此组织一次单节点更新请求：保留全部已绑定盘，
    再按需调整未绑定盘或增加新盘。
    """
    pvs = store.node_pvs(node_name)
    if pvs is None:
        raise HTTPException(status_code=404, detail=f"节点不存在: {node_name}")
    rem = store.remaining()
    node = next(n for n in rem["nodes"] if n["name"] == node_name)
    return {"node": node, "pvs": pvs}


@app.put(
    "/api/nodes/{node_name}/inventory",
    tags=["节点清单"],
    summary="更新单个现有节点的 CPU 总量与该节点完整 PV 清单",
    responses={
        200: {"description": "更新成功；已生效预留保持原节点与原盘"},
        404: {"description": "节点不存在"},
        409: {
            "description": "与当时已生效的占用冲突；返回冲突批次与资源，清单不变"
        },
        422: {"description": "请求不合法（如盘名重名、数值非法等）"},
    },
)
def update_node_inventory(node_name: str, req: NodeInventoryUpdate):
    """值班员给节点加 CPU 或撤掉空闲盘时，更新该节点清单，保留已预留作业。

    - 只改这一个节点；其它节点的批次可继续预留与释放；
    - 新 CPU 总量须覆盖该节点已预留的 CPU；
    - `pvs` 是该节点 *完整* 的盘清单：每一块已绑定的盘都必须保留，
      容量不得小于绑定 Pod 的原 PVC；未绑定的盘可撤掉；
    - 盘名须全局唯一（不得与其它节点的盘重名）；
    - 接受或拒绝都以当时已生效的占用为准。冲突返回 409 并指出批次和资源，
      原清单继续保留；成功后新提交（含在途排程）按新清单搜索，
      旧批次仍可按原 batch_id 释放。
    """
    try:
        return store.update_node(node_name, req.cpu_total, [p.model_dump() for p in req.pvs])
    except NodeNotFound as e:
        raise HTTPException(status_code=404, detail=str(e))
    except NodeUpdateConflict as e:
        return JSONResponse(
            status_code=409,
            content={
                "detail": {
                    "updated": False,
                    "node": node_name,
                    "reason": e.reason,
                    "conflicts": e.conflicts,
                }
            },
        )
    except NodeUpdateInvalid as e:
        raise HTTPException(status_code=422, detail=str(e))


# --------------------------------------------------------------------------- #
# 余量查询（排程期间可随时调用，读已生效数据）
# --------------------------------------------------------------------------- #
@app.get(
    "/api/remaining",
    tags=["调度"],
    summary="查询已生效的节点 CPU 余量与 PV 占用情况",
    response_model=RemainingResponse,
)
def get_remaining():
    return store.remaining()


# --------------------------------------------------------------------------- #
# 整批调度
# --------------------------------------------------------------------------- #
def _normalize_pods(req: BatchRequest) -> list[dict]:
    pods = []
    seen: set[str] = set()
    for idx, p in enumerate(req.pods, start=1):
        pid = p.id or f"pod-{idx}"
        if pid in seen:
            raise HTTPException(
                status_code=422, detail=f"批次内 Pod 标识重复: {pid}"
            )
        seen.add(pid)
        pods.append(
            {
                "id": pid,
                "cpu": float(p.cpu),
                "pvc_capacity": float(p.pvc_capacity),
            }
        )
    return pods


@app.post(
    "/api/schedule",
    tags=["调度"],
    summary="提交一批 Pod（至多 8 个）整批调度并一次性预留",
    response_model=Optional[BatchScheduledResponse],
    responses={
        409: {"model": UnschedulableResponse, "description": "整批排不下，未占用任何资源"},
        422: {"description": "请求参数不合法"},
    },
)
async def schedule_batch(req: BatchRequest):
    pods = _normalize_pods(req)
    # 搜索是 CPU 密集型纯函数，放到线程池执行，避免阻塞事件循环；
    # 这样其它请求（如 GET /api/remaining）在排程期间仍可被处理。
    result, reason, detail = await asyncio.to_thread(store.schedule_batch, pods)
    if result is None:
        raise HTTPException(
            status_code=409,
            detail={"scheduled": False, "reason": reason, "detail": detail},
        )
    return result


# --------------------------------------------------------------------------- #
# 预留管理
# --------------------------------------------------------------------------- #
@app.get("/api/reservations", tags=["预留"], summary="查看全部已生效批次")
def list_reservations():
    return {"reservations": store.list_reservations()}


@app.post(
    "/api/reservations/release/{batch_id}",
    tags=["预留"],
    summary="释放指定批次，归还其 CPU 与本地 PV",
)
def release_reservation(batch_id: str):
    ok = store.release_batch(batch_id)
    if not ok:
        raise HTTPException(status_code=404, detail=f"批次不存在: {batch_id}")
    return {"released": batch_id}


@app.post("/api/reset", tags=["预留"], summary="清空全部预留，恢复清单初始余量")
def reset_reservations():
    store.reset_reservations()
    return {"reset": True}
