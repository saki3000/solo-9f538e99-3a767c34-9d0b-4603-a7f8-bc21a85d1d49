"""线程安全的集群库存与预留存储（进程内存态）。

并发模型：
  1. 调度搜索是 CPU 密集的纯函数，在锁 *外* 基于快照进行，
     因此排程期间 GET /api/remaining 仍可立即读到已生效余量；
  2. 提交时在锁内按 *资源* 复核（目标 PV 仍在且空闲、目标节点 CPU 仍够），
     校验通过才一次性预留。按资源复核而不是全局版本号一致，因此
     对其它节点的清单更新、并发预留/释放不会让落在可用资源上的批次失败；
  3. 复核失败（例如在途排程期间目标节点清单被更新、所需盘被删）即基于
     新快照重新搜索，保证更新成功后所有在途排程都按新清单提交；
  4. 搜索失败的批次不写入任何状态，即"排不下就不占资源"。
"""
from __future__ import annotations

import threading
import uuid
from copy import deepcopy
from typing import Dict, List, Optional, Tuple

from .node_update import normalize_node_update, validate_node_update
from .scheduler import Snapshot, diagnose, schedule


class InventoryError(ValueError):
    """清单本身不合法（重名、PV 引用了不存在的节点等）。"""


class ConcurrentCommitError(Exception):
    """快照过期：取快照后有别的批次先预留了，需要重试。"""


class Store:
    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._version = 0
        self._nodes: Dict[str, dict] = {}
        self._pvs: Dict[str, dict] = {}
        self._reservations: Dict[str, dict] = {}

    # ------------------------------------------------------------------ #
    # 清单管理
    # ------------------------------------------------------------------ #
    def load_inventory(self, nodes: List[dict], pvs: List[dict]) -> None:
        """整体替换节点空闲 CPU 与本地 PV 清单，并清空所有预留。"""
        norm_nodes: Dict[str, dict] = {}
        for n in nodes:
            name = n["name"]
            if name in norm_nodes:
                raise InventoryError(f"节点名称重复: {name}")
            norm_nodes[name] = {
                "name": name,
                "cpu_total": float(n["cpu_total"]),
                "cpu_reserved": 0.0,
            }

        norm_pvs: Dict[str, dict] = {}
        for p in pvs:
            name = p["name"]
            if name in norm_pvs:
                raise InventoryError(f"PV 名称重复: {name}")
            if p["node"] not in norm_nodes:
                raise InventoryError(
                    f"PV {name} 标注的节点 {p['node']} 不在节点清单中"
                )
            norm_pvs[name] = {
                "name": name,
                "node": p["node"],
                "capacity": float(p["capacity"]),
                "available": True,
                "bound_pod": None,
                "bound_batch": None,
            }

        with self._lock:
            self._nodes = norm_nodes
            self._pvs = norm_pvs
            self._reservations = {}
            self._version += 1

    # ------------------------------------------------------------------ #
    # 单节点清单更新（保留其它节点与已生效预留）
    # ------------------------------------------------------------------ #
    def update_node(
        self, node_name: str, cpu_total, pvs: List[dict]
    ) -> dict:
        """更新某节点的 CPU 总量与该节点完整的本地 PV 清单。

        - 只影响该节点，其它节点及全部已生效预留不变；
        - 先在锁外基于快照核对（核对期间余量查询与其它节点的预留/释放不受
          阻塞），再在锁内基于 *当时* 已生效的占用做最终决定；
        - 冲突抛 NodeUpdateConflict（409），请求非法抛 NodeUpdateInvalid（422），
          节点不存在抛 NodeNotFound（404）。
        """
        update = normalize_node_update(cpu_total, pvs)

        # 1) 锁外预核对：快速失败并给出冲突明细，不长期持有全局锁。
        snap_nodes, snap_pvs, snap_res = self._inventory_snapshot()
        validate_node_update(
            node_name,
            update["cpu_total"],
            update["pvs"],
            snap_nodes,
            snap_pvs,
            snap_res,
        )

        # 2) 锁内最终核对 + 应用：以当时已生效的占用为准（期间可能有新预留/释放）。
        with self._lock:
            validate_node_update(
                node_name,
                update["cpu_total"],
                update["pvs"],
                self._nodes,
                self._pvs,
                self._reservations,
            )

            node = self._nodes[node_name]
            self._apply_node_update(node, update)

            self._version += 1
            return {
                "updated": node_name,
                "cpu_total": node["cpu_total"],
                "cpu_reserved": node["cpu_reserved"],
                "cpu_available": node["cpu_total"] - node["cpu_reserved"],
                "pvs": [
                    {
                        "name": p["name"],
                        "node": p["node"],
                        "capacity": p["capacity"],
                        "available": p["available"],
                        "bound_pod": p["bound_pod"],
                        "bound_batch": p["bound_batch"],
                    }
                    for p in self._pvs.values()
                    if p["node"] == node_name
                ],
            }

    def _inventory_snapshot(self):
        """复制节点/PV/预留的当前状态，供锁外核对使用。"""
        with self._lock:
            return (
                deepcopy(self._nodes),
                deepcopy(self._pvs),
                deepcopy(self._reservations),
            )

    def _apply_node_update(self, node: dict, update: dict) -> None:
        """锁内应用更新：原地修改节点与 PV 记录，已绑定盘的原绑定信息保留。"""
        node_name = node["name"]
        node["cpu_total"] = update["cpu_total"]

        requested = {p["name"]: p for p in update["pvs"]}

        # 1) 删除该节点上不再出现在新清单里的盘（校验已保证不会删掉已绑定的盘）。
        for name in [n for n, p in self._pvs.items() if p["node"] == node_name]:
            if name not in requested:
                del self._pvs[name]

        # 2) 新增或调整容量；已绑定盘的绑定信息保持不变。
        for name, spec in requested.items():
            pv = self._pvs.get(name)
            if pv is None:
                self._pvs[name] = {
                    "name": name,
                    "node": node_name,
                    "capacity": spec["capacity"],
                    "available": True,
                    "bound_pod": None,
                    "bound_batch": None,
                }
            else:
                pv["capacity"] = spec["capacity"]

    def node_pvs(self, node_name: str) -> Optional[List[dict]]:
        """返回某节点当前的全部 PV 记录（不存在返回 None）。"""
        with self._lock:
            if node_name not in self._nodes:
                return None
            return [
                deepcopy(p) for p in self._pvs.values() if p["node"] == node_name
            ]

    # ------------------------------------------------------------------ #
    # 快照与余量查询（排程期间也可调用）
    # ------------------------------------------------------------------ #
    def snapshot(self) -> Tuple[Snapshot, int]:
        with self._lock:
            return Snapshot(
                cpu_available={
                    name: n["cpu_total"] - n["cpu_reserved"]
                    for name, n in self._nodes.items()
                },
                pv_records=list(self._pvs.values()),
            ), self._version

    def remaining(self) -> dict:
        with self._lock:
            return {
                "version": self._version,
                "nodes": [
                    {
                        "name": n["name"],
                        "cpu_total": n["cpu_total"],
                        "cpu_reserved": n["cpu_reserved"],
                        "cpu_available": n["cpu_total"] - n["cpu_reserved"],
                    }
                    for n in self._nodes.values()
                ],
                "pvs": [deepcopy(p) for p in self._pvs.values()],
                "reserved_pod_count": sum(
                    len(r["placements"]) for r in self._reservations.values()
                ),
                "reservation_count": len(self._reservations),
            }

    def list_reservations(self) -> List[dict]:
        with self._lock:
            return list(self._reservations.values())

    # ------------------------------------------------------------------ #
    # 调度事务
    # ------------------------------------------------------------------ #
    def schedule_batch(
        self, pods: List[dict], max_retries: int = 5
    ) -> Tuple[Optional[dict], Optional[str], Optional[dict]]:
        """整批调度 + 一次性预留。

        返回 (成功结果, None, None) 或 (None, reason, detail)。
        成功结果含 batch_id 与每个 Pod 的 node/pv。
        """
        last_reason = "未知原因"
        last_detail: Optional[dict] = None
        for _ in range(max_retries):
            snap, version = self.snapshot()
            placements = schedule(pods, snap)
            if placements is None:
                last_reason = diagnose(pods, snap)
                last_detail = {"version": version, "pod_count": len(pods)}
                # 当前已生效余量下无解。再确认期间没有并发写：
                # 若版本已变，可能是清单/预留刚变，基于新状态再试一次。
                with self._lock:
                    if self._version != version:
                        continue
                return None, last_reason, last_detail
            try:
                batch_id = self._commit(placements)
            except ConcurrentCommitError:
                continue  # 目标资源已变（盘被撤/CPU 下调/被抢），基于新清单重排
            result = {
                "scheduled": True,
                "batch_id": batch_id,
                "placements": placements,
            }
            return result, None, None

        # 重试耗尽：若最后一次是"确实排不下"，给出真实原因而不是笼统的并发冲突。
        if last_detail is not None:
            return None, last_reason, last_detail
        return None, "并发冲突过多，多次重试后仍未能预留资源", {
            "retries": max_retries,
        }

    def _commit(self, placements: List[dict]) -> str:
        """锁内按 *具体资源* 复核后一次性扣减 CPU、绑定 PV。

        不再要求全局版本号一致：只要目标盘仍属于目标节点且空闲、目标节点
        CPU 仍够，就允许提交。这样其它节点的清单更新、并发预留/释放不会
        误伤落在可用资源上的批次；而目标资源确实变了（盘被删、CPU 下调、
        被别的批次抢走）时抛 ConcurrentCommitError，上层基于新清单重排。
        """
        with self._lock:
            used_pv = set()
            cpu_delta: Dict[str, float] = {}
            for item in placements:
                pv_name = item["pv"]
                node = item["node"]
                if pv_name not in self._pvs or node not in self._nodes:
                    raise ConcurrentCommitError("inventory changed: missing node/pv")
                pv = self._pvs[pv_name]
                if not pv["available"] or pv_name in used_pv:
                    raise ConcurrentCommitError(f"pv {pv_name} no longer available")
                if pv["node"] != node:
                    raise ConcurrentCommitError(f"pv {pv_name} node affinity broken")
                if pv["capacity"] + 1e-9 < item["pvc_capacity"]:
                    raise ConcurrentCommitError(f"pv {pv_name} capacity changed")
                used_pv.add(pv_name)
                cpu_delta[node] = cpu_delta.get(node, 0.0) + item["cpu"]

            for node, delta in cpu_delta.items():
                avail = (
                    self._nodes[node]["cpu_total"] - self._nodes[node]["cpu_reserved"]
                )
                if avail + 1e-9 < delta:
                    raise ConcurrentCommitError(f"node {node} cpu overcommit")

            # 全部校验通过，一次性生效
            batch_id = f"batch-{uuid.uuid4().hex[:12]}"
            for item in placements:
                pv = self._pvs[item["pv"]]
                pv["available"] = False
                pv["bound_pod"] = item["pod_id"]
                pv["bound_batch"] = batch_id
                self._nodes[item["node"]]["cpu_reserved"] += item["cpu"]

            self._reservations[batch_id] = {
                "batch_id": batch_id,
                "placements": deepcopy(placements),
            }
            self._version += 1
            return batch_id

    # ------------------------------------------------------------------ #
    # 释放 / 重置（演练管理接口与测试用）
    # ------------------------------------------------------------------ #
    def release_batch(self, batch_id: str) -> bool:
        with self._lock:
            res = self._reservations.pop(batch_id, None)
            if res is None:
                return False
            for item in res["placements"]:
                pv = self._pvs.get(item["pv"])
                if pv is not None and pv.get("bound_batch") == batch_id:
                    pv["available"] = True
                    pv["bound_pod"] = None
                    pv["bound_batch"] = None
                node = self._nodes.get(item["node"])
                if node is not None:
                    node["cpu_reserved"] = max(
                        0.0, node["cpu_reserved"] - item["cpu"]
                    )
            self._version += 1
            return True

    def reset_reservations(self) -> None:
        with self._lock:
            for pv in self._pvs.values():
                pv["available"] = True
                pv["bound_pod"] = None
                pv["bound_batch"] = None
            for n in self._nodes.values():
                n["cpu_reserved"] = 0.0
            self._reservations.clear()
            self._version += 1


# 单例存储
store = Store()
