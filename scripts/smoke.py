"""端到端冒烟：对运行中的 uvicorn 发真实 HTTP 请求。

会在开头整体重置为默认清单（data/inventory.json），因此对同一服务可重复运行。
"""
import concurrent.futures as cf
import json
import os
import urllib.request

BASE = "http://127.0.0.1:8000"
DEFAULT_INVENTORY = os.path.join(
    os.path.dirname(os.path.abspath(__file__)), "..", "data", "inventory.json"
)


def call(method, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        BASE + path, data=data, method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req) as r:
            return r.status, json.loads(r.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read())


def get_text(path):
    """GET 一个非 JSON 响应（如 /docs 的 HTML 页面）。"""
    req = urllib.request.Request(BASE + path, method="GET")
    try:
        with urllib.request.urlopen(req) as r:
            return r.status, r.read().decode("utf-8", "replace")
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode("utf-8", "replace")


# 0. 干净起点：整体恢复默认清单（同时清空预留），保证可重复运行
with open(DEFAULT_INVENTORY, "r", encoding="utf-8") as f:
    default_inv = json.load(f)
st, r = call("POST", "/api/inventory", default_inv)
assert st == 200, r
call("POST", "/api/reset")

# 1. 大小盘混排：1 个 150G 大 PVC + 2 个 10G 小 PVC
st, r = call("POST", "/api/schedule", {"pods": [
    {"id": "big", "cpu": 2, "pvc_capacity": 150},
    {"id": "sm1", "cpu": 1, "pvc_capacity": 10},
    {"id": "sm2", "cpu": 1, "pvc_capacity": 10},
]})
print("[1] mixed batch:", st)
for p in r["placements"]:
    print("   ", p["pod_id"], "->", p["node"], "/", p["pv"])
assert st == 200
by = {p["pod_id"]: p for p in r["placements"]}
assert by["big"]["pv"] == "pv-n1-large"
assert "large" not in by["sm1"]["pv"] and "large" not in by["sm2"]["pv"]

# 2. 排不下的批次：要 3 块 >=150G 的盘，只剩 1 块大盘
st_before, before = call("GET", "/api/remaining")
st, r = call("POST", "/api/schedule", {"pods": [
    {"id": "x1", "cpu": 1, "pvc_capacity": 150},
    {"id": "x2", "cpu": 1, "pvc_capacity": 150},
    {"id": "x3", "cpu": 1, "pvc_capacity": 150},
]})
print("[2] unschedulable:", st, "->", r["detail"]["reason"])
assert st == 409
_, after = call("GET", "/api/remaining")
assert before == after, "失败批次不得改变任何余量"
print("    余量前后一致，未占用任何资源 OK")

# 3. 两批并发提交（真实线程并发）
call("POST", "/api/reset")
batch = {"pods": [
    {"id": "A1", "cpu": 4, "pvc_capacity": 20},
    {"id": "A2", "cpu": 4, "pvc_capacity": 20},
]}
batch2 = {"pods": [
    {"id": "B1", "cpu": 4, "pvc_capacity": 20},
    {"id": "B2", "cpu": 4, "pvc_capacity": 20},
]}
with cf.ThreadPoolExecutor(max_workers=2) as ex:
    futs = [
        ex.submit(call, "POST", "/api/schedule", batch),
        ex.submit(call, "POST", "/api/schedule", batch2),
    ]
    results = [f.result() for f in futs]
print("[3] concurrent batches:", [s for s, _ in results])
assert all(s == 200 for s, _ in results)
disks = [p["pv"] for _, body in results for p in body["placements"]]
assert len(disks) == len(set(disks)), "两批不得共用盘"
print("    两批 PV 互不相交:", sorted(disks))

# 4. 排程期间查询余量：与一个大调度请求并发，查询始终 200
def slow_schedule():
    return call("POST", "/api/schedule", {"pods": [
        {"id": f"c{i}", "cpu": 1, "pvc_capacity": 10} for i in range(8)
    ]})

with cf.ThreadPoolExecutor(max_workers=2) as ex:
    f_sched = ex.submit(slow_schedule)
    codes = []
    for _ in range(10):
        s, _ = call("GET", "/api/remaining")
        codes.append(s)
    sched_code, sched_body = f_sched.result()
print("[4] concurrent reads during scheduling:", set(codes),
      "| schedule result:", sched_code)
assert set(codes) == {200}

# 5. 最终余量核对：CPU 不超用、盘绑定唯一
_, rem = call("GET", "/api/remaining")
for n in rem["nodes"]:
    assert n["cpu_reserved"] <= n["cpu_total"] + 1e-9, n
used = [p for p in rem["pvs"] if not p["available"]]
assert len(used) == len({p["name"] for p in used})
print("[5] nodes:")
for n in rem["nodes"]:
    print("   ", n["name"], "reserved", n["cpu_reserved"], "/", n["cpu_total"])
print("    bound PVs:", [(p["name"], p["bound_pod"]) for p in used])
print("ALL SMOKE CHECKS PASSED")

# 6. /docs 独立入口与节点清单查询
st, page = get_text("/docs/node-update")
assert st == 200 and "/docs/node-update/openapi.json" in page
st, sub = call("GET", "/docs/node-update/openapi.json")
assert st == 200 and "/api/nodes/{node_name}/inventory" in sub["paths"]
assert "/api/schedule" not in sub["paths"]
st, node_inv = call("GET", "/api/nodes/node-1/inventory")
assert st == 200, node_inv
print("[6] node-update entry OK; node-1 pvs:", [p["name"] for p in node_inv["pvs"]])

# 7. 同节点抢占：预留作业占着大盘，尝试撤掉该盘 -> 409 指出批次与资源，原清单不变
call("POST", "/api/reset")
st, r = call("POST", "/api/schedule", {"pods": [{"id": "holder", "cpu": 2, "pvc_capacity": 150}]})
assert st == 200, r
batch_id = r["batch_id"]
pv_used = r["placements"][0]["pv"]
_, before_inv = call("GET", "/api/inventory")
st, r = call("PUT", "/api/nodes/node-1/inventory", {
    "cpu_total": 8,
    "pvs": [
        {"name": "pv-n1-small-a", "capacity": 20},
        {"name": "pv-n1-small-b", "capacity": 20},
    ],
})
print("[7] remove bound disk ->", st)
assert st == 409, r
conflict = r["detail"]["conflicts"][0]
assert conflict["batch_id"] == batch_id and conflict["resource"] == f"pv:{pv_used}"
_, after_inv = call("GET", "/api/inventory")
assert before_inv == after_inv, "409 后原清单必须保持不变"
print("    conflict:", conflict["resource"], "batch", conflict["batch_id"], "OK")

# 8. 合法更新：加 CPU、撤空闲盘、保留已绑定盘；旧批次仍可按原编号释放
st, r = call("PUT", "/api/nodes/node-1/inventory", {
    "cpu_total": 12,
    "pvs": [
        {"name": "pv-n1-small-a", "capacity": 20},
        {"name": pv_used, "capacity": 200},
        {"name": "pv-n1-new", "capacity": 100},
    ],
})
assert st == 200, r
print("[8] update node-1 CPU=12, dropped idle disk, kept", pv_used, "OK")
st, rem = call("GET", "/api/remaining")
n1 = next(n for n in rem["nodes"] if n["name"] == "node-1")
assert n1["cpu_total"] == 12 and n1["cpu_reserved"] == 2
bound = [p for p in rem["pvs"] if p["name"] == pv_used][0]
assert bound["available"] is False and bound["bound_batch"] == batch_id
# 被撤掉的是未绑定的空闲盘（pv-n1-small-b），已绑定的盘仍在
assert "pv-n1-small-b" not in {p["name"] for p in rem["pvs"]}
st, rel = call("POST", f"/api/reservations/release/{batch_id}")
assert st == 200, rel
print("    old batch released by original id OK")

# 9. 跨节点连续写入：目标节点连续更新时，另一节点上的批次持续预留/释放
nodes = [{"name": "node-1", "cpu_total": 8}, {"name": "node-2", "cpu_total": 16}]
pvs = [{"name": "n1-big", "node": "node-1", "capacity": 200}] + [
    {"name": f"n2-fit-{i}", "node": "node-2", "capacity": 10} for i in range(6)
]
st, r = call("POST", "/api/inventory", {"nodes": nodes, "pvs": pvs})
assert st == 200, r
ok = 0
for i in range(6):
    st, r = call("POST", "/api/schedule", {"pods": [{"id": f"s{i}", "cpu": 1, "pvc_capacity": 10}]})
    assert st == 200, r
    assert r["placements"][0]["node"] == "node-2", r
    ok += 1
    st, _ = call("PUT", "/api/nodes/node-1/inventory", {
        "cpu_total": 8 + i,
        "pvs": [{"name": "n1-big", "capacity": 200}]
        + ([{"name": "n1-tmp", "capacity": 40}] if i % 2 else []),
    })
    assert st == 200
    st, _ = call("POST", f"/api/reservations/release/{r['batch_id']}")
    assert st == 200
print(f"[9] cross-node consecutive writes: {ok}/{ok} other-node batches reserved+released OK")

# 10. 在途排程按新清单提交：用并发线程在更新 node-1 的同时提交落在 node-2 的批次
def _edge():
    return call("POST", "/api/schedule", {"pods": [{"id": "edge", "cpu": 1, "pvc_capacity": 10}]})

call("POST", "/api/reset")
with cf.ThreadPoolExecutor(max_workers=2) as ex:
    f_upd = ex.submit(
        lambda: [call("PUT", "/api/nodes/node-1/inventory", {
            "cpu_total": 8 + i,
            "pvs": [{"name": "n1-big", "capacity": 200}]
            + ([{"name": "n1-tmp", "capacity": 40}] if i % 2 else []),
        })[0] for i in range(6)]
    )
    f_sched = ex.submit(_edge)
    upd_codes = f_upd.result()
    st, body = f_sched.result()
print("[10] in-flight schedule during updates:", st, "| update codes:", set(upd_codes))
assert st == 200, body
assert body["placements"][0]["pv"] not in {"n1-big", "n1-tmp"}

# 11. 最终一致性
_, rem = call("GET", "/api/remaining")
for n in rem["nodes"]:
    assert n["cpu_reserved"] <= n["cpu_total"] + 1e-9, n
print("[11] final remaining consistent; ALL NODE-UPDATE SMOKE CHECKS PASSED")
