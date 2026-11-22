"""单节点清单更新（/docs 独立入口）的行为测试。

覆盖：
- 独立入口与节点清单查询；
- 加 CPU / 加盘 / 撤空闲盘；
- 已预留作业的保护（CPU 覆盖、已绑定盘保留、容量不低于原 PVC）；
- 盘名全局唯一；
- 409 冲突指出批次与资源，且原清单不变；
- 成功后旧批次仍可按原编号释放、新排程按新清单搜索；
- 更新期间其它节点可继续预留/释放、余量可查；
- 连续更新目标节点时其它节点的批次仍成功（含在途排程按新清单提交）。
"""
from __future__ import annotations

import asyncio
import threading
import time

import httpx
import pytest
from fastapi.testclient import TestClient

from app.inventory import DEFAULT_INVENTORY_PATH, load_inventory_file
from app.main import app
from app.scheduler import Snapshot
from app.store import store


@pytest.fixture(autouse=True)
def _fresh_store():
    load_inventory_file(DEFAULT_INVENTORY_PATH)
    yield
    store.reset_reservations()


def _client() -> TestClient:
    return TestClient(app)


async def _aclient():
    return httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    )


def _pod(pid, cpu, pvc):
    return {"id": pid, "cpu": cpu, "pvc_capacity": pvc}


def _node_pvs(c, node):
    return c.get(f"/api/nodes/{node}/inventory").json()["pvs"]


NODE1_PVS = [    {"name": "pv-n1-small-a", "capacity": 20},
    {"name": "pv-n1-small-b", "capacity": 20},
    {"name": "pv-n1-large", "capacity": 200},
]
NODE2_PVS = [
    {"name": "pv-n2-small-a", "capacity": 20},
    {"name": "pv-n2-large", "capacity": 200},
]


def test_docs_independent_entry_lists_only_node_inventory():
    with _client() as c:
        page = c.get("/docs/node-update")
        assert page.status_code == 200
        assert "text/html" in page.headers.get("content-type", "")

        sub = c.get("/docs/node-update/openapi.json").json()
        assert "/api/nodes/{node_name}/inventory" in sub["paths"]
        methods = set(sub["paths"]["/api/nodes/{node_name}/inventory"])
        assert {"get", "put"} <= methods
        # 独立入口不应混入整批调度等无关接口
        assert "/api/schedule" not in sub["paths"]
        # 主文档入口仍包含全部接口
        assert "/api/nodes/{node_name}/inventory" in c.get("/openapi.json").json()["paths"]


def test_get_node_inventory_unknown_node_404():
    with _client() as c:
        assert c.get("/api/nodes/ghost/inventory").status_code == 404


def test_update_adds_cpu_and_removes_idle_disk(tmp_path):
    with _client() as c:
        # 先占一块盘，确保撤盘操作不影响已预留作业
        r = c.post("/api/schedule", json={"pods": [_pod("w", 4, 20)]})
        assert r.status_code == 200
        batch_id = r.json()["batch_id"]

        # 撤掉未绑定的 small-b、加 CPU、加新盘
        body = {
            "cpu_total": 12,
            "pvs": [
                {"name": "pv-n1-small-a", "capacity": 20},
                {"name": "pv-n1-large", "capacity": 200},
                {"name": "pv-n1-extra", "capacity": 100},
            ],
        }
        r = c.put("/api/nodes/node-1/inventory", json=body)
        assert r.status_code == 200, r.text
        data = r.json()
        assert data["cpu_total"] == 12
        names = {p["name"] for p in data["pvs"]}
        assert "pv-n1-small-b" not in names
        assert "pv-n1-extra" in names
        # 已预留作业仍在原节点原盘上，CPU 预留计数保持
        rem = c.get("/api/remaining").json()
        n1 = next(n for n in rem["nodes"] if n["name"] == "node-1")
        assert n1["cpu_total"] == 12 and n1["cpu_reserved"] == 4
        bound = [p for p in rem["pvs"] if not p["available"] and p["node"] == "node-1"]
        assert len(bound) == 1 and bound[0]["bound_batch"] == batch_id
        # 新盘可被新批次使用
        r2 = c.post("/api/schedule", json={"pods": [_pod("x", 8, 100)]})
        assert r2.status_code == 200
        assert {p["pod_id"]: p for p in r2.json()["placements"]}["x"]["pv"] == "pv-n1-extra"


def test_removing_bound_disk_conflicts_with_409_and_keeps_original():
    with _client() as c:
        r = c.post("/api/schedule", json={"pods": [_pod("keep", 2, 150)]})
        batch_id = r.json()["batch_id"]
        pv_used = r.json()["placements"][0]["pv"]

        before = c.get("/api/inventory").json()
        body = {
            "cpu_total": 8,
            "pvs": [
                {"name": "pv-n1-small-a", "capacity": 20},
                {"name": "pv-n1-small-b", "capacity": 20},
            ],
        }
        r = c.put("/api/nodes/node-1/inventory", json=body)
        assert r.status_code == 409, r.text
        detail = r.json()["detail"]
        assert detail["updated"] is False
        assert {x["batch_id"] for x in detail["conflicts"]} == {batch_id}
        assert f"pv:{pv_used}" in {x["resource"] for x in detail["conflicts"]}
        assert all(x["node"] == "node-1" for x in detail["conflicts"])
        # 拒绝后清单完全保持原样
        after = c.get("/api/inventory").json()
        assert after == before
        # 原批次仍可正常释放
        assert c.post(f"/api/reservations/release/{batch_id}").status_code == 200


def test_shrinking_bound_disk_below_pvc_conflicts():
    with _client() as c:
        r = c.post("/api/schedule", json={"pods": [_pod("big", 1, 150)]})
        batch_id = r.json()["batch_id"]
        pv_used = r.json()["placements"][0]["pv"]
        body = {
            "cpu_total": 8,
            "pvs": [
                {"name": "pv-n1-small-a", "capacity": 20},
                {"name": "pv-n1-small-b", "capacity": 20},
                {"name": pv_used, "capacity": 149},
            ],
        }
        r = c.put("/api/nodes/node-1/inventory", json=body)
        assert r.status_code == 409, r.text
        conflict = next(
            x for x in r.json()["detail"]["conflicts"] if x["resource"] == f"pv:{pv_used}"
        )
        assert conflict["batch_id"] == batch_id
        assert conflict["required"] == 150 and conflict["provided"] == 149
        assert c.get("/api/inventory").json()["pvs"] != []


def test_shrinking_bound_disk_to_exact_pvc_is_accepted():
    with _client() as c:
        r = c.post("/api/schedule", json={"pods": [_pod("big", 1, 150)]})
        pv_used = r.json()["placements"][0]["pv"]
        body = {
            "cpu_total": 8,
            "pvs": [
                {"name": "pv-n1-small-a", "capacity": 20},
                {"name": "pv-n1-small-b", "capacity": 20},
                {"name": pv_used, "capacity": 150},
            ],
        }
        assert c.put("/api/nodes/node-1/inventory", json=body).status_code == 200
        rem = c.get("/api/remaining").json()
        pv = next(p for p in rem["pvs"] if p["name"] == pv_used)
        assert pv["capacity"] == 150 and pv["available"] is False


def test_cpu_total_below_reserved_conflicts():
    with _client() as c:
        r = c.post("/api/schedule", json={"pods": [_pod("a", 3, 20), _pod("b", 3, 20)]})
        batch_id = r.json()["batch_id"]
        body = {"cpu_total": 5, "pvs": NODE1_PVS}
        r = c.put("/api/nodes/node-1/inventory", json=body)
        assert r.status_code == 409
        detail = r.json()["detail"]
        assert detail["conflicts"][0]["batch_id"] == batch_id
        assert detail["conflicts"][0]["resource"] == "cpu"
        assert detail["conflicts"][0]["required"] == 6
        assert detail["conflicts"][0]["provided"] == 5
        # 恰好等于已预留在用量则接受
        body["cpu_total"] = 6
        assert c.put("/api/nodes/node-1/inventory", json=body).status_code == 200


def test_pv_name_must_be_globally_unique():
    with _client() as c:
        # 在 node-1 的清单里塞入 node-2 已用的盘名 -> 422
        body = {
            "cpu_total": 8,
            "pvs": NODE1_PVS + [{"name": "pv-n2-large", "capacity": 100}],
        }
        r = c.put("/api/nodes/node-1/inventory", json=body)
        assert r.status_code == 422
        # 就地复用本节点已有盘名是允许的（这不是重名，而是同一块盘）
        assert (
            c.put(
                "/api/nodes/node-1/inventory",
                json={"cpu_total": 8, "pvs": NODE1_PVS},
            ).status_code
            == 200
        )


def test_duplicate_name_inside_node_body_is_422():
    with _client() as c:
        body = {
            "cpu_total": 8,
            "pvs": [
                {"name": "dup", "capacity": 20},
                {"name": "dup", "capacity": 30},
            ],
        }
        assert c.put("/api/nodes/node-1/inventory", json=body).status_code == 422


def test_old_batch_releasable_by_id_after_update():
    with _client() as c:
        r = c.post("/api/schedule", json={"pods": [_pod("p", 4, 20)]})
        batch_id = r.json()["batch_id"]
        pv_used = r.json()["placements"][0]["pv"]
        new_pvs = [p for p in NODE1_PVS if p["name"] != "pv-n1-small-b"]
        assert (
            c.put(
                "/api/nodes/node-1/inventory",
                json={"cpu_total": 10, "pvs": new_pvs},
            ).status_code
            == 200
        )
        # 旧编号释放后，归还到仍在清单中的原盘与节点 CPU
        assert c.post(f"/api/reservations/release/{batch_id}").status_code == 200
        rem = c.get("/api/remaining").json()
        pv = next(p for p in rem["pvs"] if p["name"] == pv_used)
        assert pv["available"] is True
        n1 = next(n for n in rem["nodes"] if n["name"] == "node-1")
        assert n1["cpu_reserved"] == 0 and n1["cpu_total"] == 10


def test_new_schedule_uses_new_inventory_and_removed_disk_is_gone():
    with _client() as c:
        # 更新后撤掉 large，150G 的 PVC 在新清单下只能落到其它节点
        body = {
            "cpu_total": 8,
            "pvs": [
                {"name": "pv-n1-small-a", "capacity": 20},
                {"name": "pv-n1-small-b", "capacity": 20},
            ],
        }
        assert c.put("/api/nodes/node-1/inventory", json=body).status_code == 200
        r = c.post("/api/schedule", json={"pods": [_pod("big", 1, 150)]})
        assert r.status_code == 200
        assert r.json()["placements"][0]["node"] != "node-1"
        # 原盘已从余量中消失
        names = {p["name"] for p in c.get("/api/remaining").json()["pvs"]}
        assert "pv-n1-large" not in names


def test_other_node_batches_schedule_and_release_during_update():
    """连续更新 node-1 的同时，node-2 的批次持续预留与释放。"""
    with _client() as c:
        # node-2 提供足量小盘；node-1 只有大盘，best-fit 会让小 Pod 落到 node-2
        nodes = [
            {"name": "node-1", "cpu_total": 8},
            {"name": "node-2", "cpu_total": 20},
        ]
        pvs = [{"name": p["name"], "node": "node-1", "capacity": p["capacity"]} for p in NODE1_PVS] + [
            {"name": f"pv-n2-small-{i}", "node": "node-2", "capacity": 10}
            for i in range(10)
        ]
        assert c.post("/api/inventory", json={"nodes": nodes, "pvs": pvs}).status_code == 200

        ids = []
        for i in range(10):
            r = c.post("/api/schedule", json={"pods": [_pod(f"n2-{i}", 2, 10)]})
            assert r.status_code == 200, r.text
            placements = r.json()["placements"]
            assert all(p["node"] == "node-2" for p in placements), placements
            ids.append(r.json()["batch_id"])

            # 目标节点连续更新（撤/加空闲盘 + 调整 CPU）
            body = {
                "cpu_total": 8 + i,
                "pvs": NODE1_PVS + ([{"name": "pv-n1-tmp", "capacity": 30}] if i % 2 else []),
            }
            assert c.put("/api/nodes/node-1/inventory", json=body).status_code == 200

            # 释放刚预留的批次，保证落点再次可用
            assert c.post(f"/api/reservations/release/{ids[-1]}").status_code == 200
        assert c.get("/api/remaining").json()["reservation_count"] == 0


def test_compatible_update_while_other_node_schedules_concurrently():
    """并发：一边更新 node-1 清单，一边在 node-2 预留/释放，互不失败。"""
    with _client() as c:
        nodes = [
            {"name": "node-1", "cpu_total": 8},
            {"name": "node-2", "cpu_total": 20},
        ]
        pvs = [{"name": p["name"], "node": "node-1", "capacity": p["capacity"]} for p in NODE1_PVS] + [
            {"name": f"pv-n2-small-{i}", "node": "node-2", "capacity": 10}
            for i in range(12)
        ]
        assert c.post("/api/inventory", json={"nodes": nodes, "pvs": pvs}).status_code == 200

    # 线程内使用 TestClient 但不进入上下文，避免再次触发 lifespan 重载清单
    def update_loop(results):
        try:
            c = TestClient(app)
            for i in range(10):
                body = {
                    "cpu_total": 8 + i,
                    "pvs": NODE1_PVS
                    + ([{"name": "pv-n1-x", "capacity": 50}] if i % 2 else []),
                }
                r = c.put("/api/nodes/node-1/inventory", json=body)
                results["updates"].append(r.status_code)
        except Exception as e:  # pragma: no cover - 调试信息
            results["error"] = repr(e)

    def schedule_loop(results):
        try:
            c = TestClient(app)
            for i in range(10):
                r = c.post("/api/schedule", json={"pods": [_pod(f"b{i}", 1, 10)]})
                results["schedules"].append(r.status_code)
                if r.status_code == 200:
                    c.post(f"/api/reservations/release/{r.json()['batch_id']}")
        except Exception as e:  # pragma: no cover
            results["error"] = repr(e)

    results = {"updates": [], "schedules": []}
    t1 = threading.Thread(target=update_loop, args=(results,))
    t2 = threading.Thread(target=schedule_loop, args=(results,))
    t1.start()
    t2.start()
    t1.join()
    t2.join()

    assert results.get("error") is None, results
    assert results["updates"] == [200] * 10, results
    # 所有批次都只落在 node-2，且落点一直可用 -> 全部成功
    assert results["schedules"] == [200] * 10, results
    # 不进入上下文，避免 lifespan 重新载入默认清单、覆盖掉本次更新结果
    c = TestClient(app)
    rem = c.get("/api/remaining").json()
    for n in rem["nodes"]:
        assert n["cpu_reserved"] <= n["cpu_total"] + 1e-9
    assert next(n for n in rem["nodes"] if n["name"] == "node-1")["cpu_total"] == 17


def test_inflight_schedule_commits_against_new_inventory(monkeypatch):
    """在途排程：旧清单搜索出的落点在新清单里已撤盘，应基于新清单重试提交。"""
    with _client() as c:
        inv = {
            "nodes": [
                {"name": "node-1", "cpu_total": 8},
                {"name": "node-2", "cpu_total": 8},
            ],
            "pvs": [
                {"name": "n1-old", "node": "node-1", "capacity": 100},
                {"name": "n1-keep", "node": "node-1", "capacity": 100},
                {"name": "n2-a", "node": "node-2", "capacity": 100},
            ],
        }
        assert c.post("/api/inventory", json=inv).status_code == 200

        import app.store as store_module

        real_scheduler_schedule = store_module.schedule
        state = {"armed": False}
        barrier = threading.Barrier(2, timeout=10)

        def slow_schedule(pods, snap):
            result = real_scheduler_schedule(pods, snap)
            if state["armed"] and result is not None:
                state["armed"] = False
                # 通知主线程：搜索已基于旧快照完成，等待其更新 node-1 清单
                barrier.wait()
                barrier.wait()
            return result

        monkeypatch.setattr(store_module, "schedule", slow_schedule)

        state["armed"] = True
        errors = {}

        def run_batch():
            try:
                # 不进入上下文，避免 lifespan 重新载入默认清单
                c2 = TestClient(app)
                r = c2.post("/api/schedule", json={"pods": [_pod("inflight", 1, 50)]})
                errors["status"] = r.status_code
                errors["body"] = r.json()
            except Exception as e:  # pragma: no cover
                errors["error"] = repr(e)

        t = threading.Thread(target=run_batch)
        t.start()
        # 等搜索在旧快照（含 n1-old）上完成
        barrier.wait()
        # 更新 node-1：撤掉 n1-old，仅保留 n1-keep
        r = c.put(
            "/api/nodes/node-1/inventory",
            json={"cpu_total": 8, "pvs": [{"name": "n1-keep", "capacity": 100}]},
        )
        assert r.status_code == 200, r.text
        barrier.wait()
        t.join()

        assert errors.get("error") is None, errors
        assert errors["status"] == 200, errors
        placement = errors["body"]["placements"][0]
        # 不能再用已撤掉的 n1-old；必须按新清单落到 n1-keep（或其它可用盘）
        assert placement["pv"] != "n1-old"
        assert placement["pv"] in {"n1-keep", "n2-a"}
        # 无残留：被撤盘不能出现绑定
        rem = c.get("/api/remaining").json()
        assert all(p["name"] != "n1-old" for p in rem["pvs"])


def test_many_consecutive_updates_dont_break_stable_other_node_batches():
    """目标节点连续更新时，只用其它节点且落点一直可用的批次都能成功。"""
    with _client() as c:
        nodes = [
            {"name": "node-1", "cpu_total": 8},
            {"name": "node-2", "cpu_total": 20},
        ]
        pvs = [{"name": p["name"], "node": "node-1", "capacity": p["capacity"]} for p in NODE1_PVS] + [
            {"name": "pv-n2-free-a", "node": "node-2", "capacity": 10},
            {"name": "pv-n2-free-b", "node": "node-2", "capacity": 10},
        ]
        assert c.post("/api/inventory", json={"nodes": nodes, "pvs": pvs}).status_code == 200

        body = {"pods": [_pod("stable", 1, 10)]}
        for i in range(8):
            r = c.post("/api/schedule", json=body)
            assert r.status_code == 200, (i, r.text)
            placements = r.json()["placements"]
            assert all(p["node"] == "node-2" for p in placements), (i, placements)
            # 只更新 node-1；node-2 的落点一直可用
            upd = {
                "cpu_total": 8 + i,
                "pvs": NODE1_PVS + ([{"name": "pv-n1-tmp", "capacity": 40}] if i % 2 else []),
            }
            assert c.put("/api/nodes/node-1/inventory", json=upd).status_code == 200
            assert c.post(f"/api/reservations/release/{r.json()['batch_id']}").status_code == 200


def test_remaining_queryable_during_node_update():
    """更新核对期间仍能查询余量。"""

    async def main():
        async with await _aclient() as client:
            async def reader():
                codes = []
                for _ in range(30):
                    codes.append((await client.get("/api/remaining")).status_code)
                    await asyncio.sleep(0)
                return codes

            body = {
                "cpu_total": 12,
                "pvs": NODE1_PVS + [{"name": "pv-n1-extra", "capacity": 60}],
            }
            codes_task = asyncio.create_task(reader())
            upd = await client.put("/api/nodes/node-1/inventory", json=body)
            codes = await codes_task
            return codes, upd

    codes, upd = asyncio.run(main())
    assert upd.status_code == 200
    assert all(code == 200 for code in codes)


def test_update_unknown_node_404():
    with _client() as c:
        r = c.put(
            "/api/nodes/ghost/inventory",
            json={"cpu_total": 8, "pvs": [{"name": "g1", "capacity": 10}]},
        )
        assert r.status_code == 404


def test_same_node_preemption_while_verifying(monkeypatch):
    """核对期间同节点出现新预留，且该预留恰好占用了要撤掉的盘 -> 409，不撤盘。

    模拟"试跑同节点抢占待撤盘"：更新请求把 n1-old 视为空闲可撤，但在锁外
    核对与锁内最终核对之间，一个同节点批次先绑定了 n1-old。最终决定必须
    依据当时已生效的占用而拒绝更新，原清单不变、新预留仍在。
    """
    with _client() as c:
        inv = {
            "nodes": [{"name": "node-1", "cpu_total": 8}],
            "pvs": [
                {"name": "n1-old", "node": "node-1", "capacity": 100},
                {"name": "n1-keep", "node": "node-1", "capacity": 100},
            ],
        }
        assert c.post("/api/inventory", json=inv).status_code == 200

        import app.store as store_module

        real_validate = store_module.validate_node_update
        gate = threading.Event()
        state = {"armed": True}

        def gated_validate(*args, **kwargs):
            # 只在锁外预核对时暂停，给同节点批次抢占的机会
            if state["armed"] and not gate.is_set():
                state["armed"] = False
                gate.set()          # 通知抢占线程可以提交
                time.sleep(0.3)     # 留出抢占窗口
            return real_validate(*args, **kwargs)

        monkeypatch.setattr(store_module, "validate_node_update", gated_validate)

        preempt = {}
        done = threading.Event()

        def preempt_batch():
            try:
                gate.wait(timeout=10)
                c2 = TestClient(app)
                r = c2.post("/api/schedule", json={"pods": [_pod("preempt", 2, 60)]})
                preempt["status"] = r.status_code
                preempt["pv"] = r.json()["placements"][0]["pv"] if r.status_code == 200 else None
            finally:
                done.set()

        t = threading.Thread(target=preempt_batch, daemon=True)
        t.start()

        # 更新请求：撤掉 n1-old，保留 n1-keep
        r = c.put(
            "/api/nodes/node-1/inventory",
            json={"cpu_total": 8, "pvs": [{"name": "n1-keep", "capacity": 100}]},
        )
        # 即便断言失败也要放行抢占线程，避免挂起测试进程
        done.wait(timeout=10)
        t.join(timeout=10)

        assert preempt.get("status") == 200, preempt
        assert preempt["pv"] == "n1-old", preempt
        assert r.status_code == 409, r.text
        detail = r.json()["detail"]
        conflict = next(
            x for x in detail["conflicts"] if x["resource"] == "pv:n1-old"
        )
        assert conflict["batch_id"]  # 指出批次
        assert conflict["pod_id"] == "preempt"
        # 原清单不变：n1-old 仍在，且仍绑定抢占批次
        rem = c.get("/api/remaining").json()
        pv = next(p for p in rem["pvs"] if p["name"] == "n1-old")
        assert pv["available"] is False and pv["bound_pod"] == "preempt"
        assert any(p["name"] == "n1-old" for p in rem["pvs"])


def test_cross_node_consecutive_writes_with_concurrent_scheduling():
    """跨节点连续写入：node-1 被连续更新时，node-2 上的批次反复预留/释放且成功。"""
    with _client() as c:
        nodes = [
            {"name": "node-1", "cpu_total": 8},
            {"name": "node-2", "cpu_total": 20},
        ]
        pvs = [{"name": "n1-big", "node": "node-1", "capacity": 200}] + [
            {"name": f"n2-{i}", "node": "node-2", "capacity": 10} for i in range(8)
        ]
        assert c.post("/api/inventory", json={"nodes": nodes, "pvs": pvs}).status_code == 200

    def writer(results):
        c = TestClient(app)
        for i in range(8):
            body = {
                "cpu_total": 8 + i,
                "pvs": [{"name": "n1-big", "capacity": 200}]
                + ([{"name": "n1-tmp", "capacity": 40}] if i % 2 else []),
            }
            results["writes"].append(c.put("/api/nodes/node-1/inventory", json=body).status_code)

    def scheduler(results):
        c = TestClient(app)
        for i in range(8):
            r = c.post("/api/schedule", json={"pods": [_pod(f"n2-{i}", 1, 10)]})
            results["schedules"].append(r.status_code)
            if r.status_code == 200:
                assert r.json()["placements"][0]["node"] == "node-2"
                c.post(f"/api/reservations/release/{r.json()['batch_id']}")

    results = {"writes": [], "schedules": []}
    t1 = threading.Thread(target=writer, args=(results,))
    t2 = threading.Thread(target=scheduler, args=(results,))
    t1.start(); t2.start(); t1.join(); t2.join()

    assert results["writes"] == [200] * 8, results
    assert results["schedules"] == [200] * 8, results
