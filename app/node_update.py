"""单个节点清单更新的校验（纯函数，可在锁外执行）。

更新范围只涉及一个节点：新的 CPU 总量 + 该节点完整的本地 PV 清单。
已生效的预留必须继续使用原来的节点和盘，因此：

- 新 CPU 总量必须覆盖该节点已预留的 CPU；
- 该节点上每一块已绑定的 PV 都必须出现在新清单中，且新容量不小于
  绑定 Pod 的原 PVC；
- 新清单里的 PV 名称必须全局唯一（不得与其它节点的盘重名）；
- 未绑定的 PV 可以删除，也可以任意调整容量。

校验只读传入的快照，不修改任何状态；调用方在锁外核对后，再于锁内基于
当时已生效的占用做最终决定。
"""
from __future__ import annotations

import math
from typing import Dict, List, Optional


EPS = 1e-9


class NodeNotFound(ValueError):
    """节点不在当前清单中（404）。"""

    def __init__(self, node_name: str) -> None:
        super().__init__(f"节点不存在: {node_name}")
        self.node_name = node_name


class NodeUpdateInvalid(ValueError):
    """请求本身不合法：非法数值、同一清单内重名、与其他节点盘重名等（422）。"""


class NodeUpdateConflict(ValueError):
    """与当时已生效的预留冲突（409），conflicts 指出批次和资源。"""

    def __init__(self, reason: str, conflicts: List[dict]) -> None:
        super().__init__(reason)
        self.reason = reason
        self.conflicts = conflicts


def normalize_node_update(cpu_total, pvs) -> dict:
    """把请求规整成内部结构；只做与占用无关的合法性检查。"""
    try:
        cpu = float(cpu_total)
    except (TypeError, ValueError):
        raise NodeUpdateInvalid("cpu_total 必须是数字")
    if not math.isfinite(cpu) or cpu <= 0:
        raise NodeUpdateInvalid("cpu_total 必须是有限正数")

    normalized: List[dict] = []
    names: set[str] = set()
    for item in pvs:
        try:
            name = str(item["name"])
            raw_cap = item["capacity"]
        except (KeyError, TypeError):
            raise NodeUpdateInvalid("每个 PV 必须提供 name 和 capacity")
        if not name:
            raise NodeUpdateInvalid("PV 名称不能为空")
        if name in names:
            raise NodeUpdateInvalid(f"同一节点 PV 清单内名称重复: {name}")
        names.add(name)
        try:
            cap = float(raw_cap)
        except (TypeError, ValueError):
            raise NodeUpdateInvalid(f"PV {name} 的 capacity 必须是数字")
        if not math.isfinite(cap) or cap <= 0:
            raise NodeUpdateInvalid(f"PV {name} 的 capacity 必须是有限正数")
        normalized.append({"name": name, "capacity": cap})

    return {"cpu_total": cpu, "pvs": normalized}


def _bound_placement(pv: dict, reservations: Dict[str, dict]) -> Optional[dict]:
    """找到绑定该 PV 的预留明细（用于读取原 PVC 容量）。"""
    res = reservations.get(pv.get("bound_batch"))
    if not res:
        return None
    for item in res.get("placements", []):
        if item.get("pv") == pv.get("name") and item.get("pod_id") == pv.get("bound_pod"):
            return item
    # 兜底：同一块盘在批次内至多出现一次
    for item in res.get("placements", []):
        if item.get("pv") == pv.get("name"):
            return item
    return None


def _node_cpu_placements(node_name: str, reservations: Dict[str, dict]) -> List[tuple]:
    out: List[tuple] = []
    for batch_id, res in reservations.items():
        for item in res.get("placements", []):
            if item.get("node") == node_name:
                out.append((batch_id, item))
    return out


def validate_node_update(
    node_name: str,
    cpu_total: float,
    requested_pvs: List[dict],
    nodes: Dict[str, dict],
    live_pvs: Dict[str, dict],
    reservations: Dict[str, dict],
) -> None:
    """基于给定快照校验更新；不合法/冲突时抛出对应异常，否则返回 None。"""
    if node_name not in nodes:
        raise NodeNotFound(node_name)

    requested = {p["name"]: p for p in requested_pvs}

    # 盘名全局唯一：新清单中的名字不能属于其它节点。
    for name in requested:
        existing = live_pvs.get(name)
        if existing is not None and existing.get("node") != node_name:
            raise NodeUpdateInvalid(
                f"PV 名称 {name} 已被节点 {existing.get('node')} 使用（盘名须全局唯一）"
            )

    conflicts: List[dict] = []

    # 1) CPU：新总量必须覆盖该节点已生效的预留。
    placements = _node_cpu_placements(node_name, reservations)
    reserved_from_placements = sum(float(i.get("cpu", 0.0)) for _, i in placements)
    reserved = max(float(nodes[node_name].get("cpu_reserved", 0.0)), reserved_from_placements)
    if cpu_total + EPS < reserved:
        detail = (
            f"节点 {node_name} 新的 CPU 总量 {cpu_total:g} 核不足以覆盖"
            f"已预留的 {reserved:g} 核"
        )
        # 逐项指出占用该节点 CPU 的批次（一个批次可能贡献多个 Pod）。
        for batch_id, item in placements:
            conflicts.append(
                {
                    "batch_id": batch_id,
                    "pod_id": item.get("pod_id"),
                    "node": node_name,
                    "resource": "cpu",
                    "detail": detail,
                    "required": reserved,
                    "provided": cpu_total,
                }
            )
        if not placements:
            conflicts.append(
                {
                    "batch_id": "(unknown)",
                    "pod_id": None,
                    "node": node_name,
                    "resource": "cpu",
                    "detail": detail,
                    "required": reserved,
                    "provided": cpu_total,
                }
            )

    # 2) PV：该节点上已绑定的盘必须保留，且容量足够原 PVC。
    for pv in live_pvs.values():
        if pv.get("node") != node_name or pv.get("available", True):
            continue
        name = pv["name"]
        batch_id = pv.get("bound_batch") or "(unknown)"
        pod_id = pv.get("bound_pod")
        if name not in requested:
            conflicts.append(
                {
                    "batch_id": batch_id,
                    "pod_id": pod_id,
                    "node": node_name,
                    "resource": f"pv:{name}",
                    "detail": (
                        f"已绑定的盘 {name}（批次 {batch_id}）必须保留在新清单中"
                    ),
                    "required": None,
                    "provided": None,
                }
            )
            continue

        bound = _bound_placement(pv, reservations)
        if bound is None:
            continue
        pvc = float(bound.get("pvc_capacity", 0.0))
        new_capacity = requested[name]["capacity"]
        if new_capacity + EPS < pvc:
            conflicts.append(
                {
                    "batch_id": batch_id,
                    "pod_id": pod_id,
                    "node": node_name,
                    "resource": f"pv:{name}",
                    "detail": (
                        f"盘 {name} 新容量 {new_capacity:g} GiB 小于"
                        f"已绑定 Pod 的原 PVC {pvc:g} GiB"
                    ),
                    "required": pvc,
                    "provided": new_capacity,
                }
            )

    if conflicts:
        reason = conflicts[0]["detail"]
        if len(conflicts) > 1:
            reason += f"（共 {len(conflicts)} 项冲突）"
        raise NodeUpdateConflict(reason, conflicts)
