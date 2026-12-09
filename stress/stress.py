#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
并发压测端（仅标准库，可离线启动）。

持续并发地：开单（幂等建单号）→ 乱序传块 → 原样重传 → 异字节冲突 → 作废 →
定稿 → 重提 → 下载；在 40% 时点调用与网页按钮相同的接口触发切流；
切流后旧库容器被停掉，仍继续跑一段时间，最后：
  - 补齐所有在途单余块并定稿下载（含切前已传部分块的"马拉松"在途单）
  - 复核切前回执在新库上逐笔有效（重传回原回执 / 重提回原号 / 作废不复活）
  - 校验两类编号跨库递增不碰撞
  - 把全量回执推给 /api/reconcile 与库内逐笔对账
任何一次合法请求失败、或非法请求未被正确拒绝，都会计入失败并非零退出。
"""
import base64
import hashlib
import json
import os
import random
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid

WEB = os.environ.get("WEB_URL", "http://web:8080")
DURATION = float(os.environ.get("DURATION_SEC", "60"))
WORKERS = int(os.environ.get("WORKERS", "10"))
TRIGGER = os.environ.get("TRIGGER_CUTOVER", "1") != "0"
CUTOVER_FRAC = float(os.environ.get("CUTOVER_FRAC", "0.4"))
MARATHON_ORDERS = int(os.environ.get("MARATHON_ORDERS", "3"))
MARATHON_CHUNKS = int(os.environ.get("MARATHON_CHUNKS", "8"))

START = time.time()
DEADLINE = START + DURATION


def log(m):
    print("[stress +%6.1fs] %s" % (time.time() - START, m), flush=True)


def api(method, path, body=None):
    data = json.dumps(body).encode("utf-8") if body is not None else None
    req = urllib.request.Request(WEB + path, data=data, method=method,
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        try:
            return e.code, e.read()
        except Exception:
            return e.code, b""
    except Exception as e:
        return 0, ("transport:%s" % e).encode("utf-8")


def jj(raw):
    try:
        return json.loads(raw)
    except Exception:
        return {"_raw": raw[:200].decode(errors="replace")
                if isinstance(raw, (bytes, bytearray)) else str(raw)}


class Ledger:
    """压测端账本：记录每一笔回执，作为对账与复核的唯一事实来源。"""

    def __init__(self):
        self.lock = threading.Lock()
        self.orders = {}            # upload_no -> order dict
        self.failures = []
        self.legal_ok = self.legal_bad = 0
        self.illegal_ok = self.illegal_bad = 0
        self.cutover_trigger_at = None

    def check(self, cond, msg, legal=True):
        with self.lock:
            if legal:
                if cond:
                    self.legal_ok += 1
                else:
                    self.legal_bad += 1
                    if len(self.failures) < 500:
                        self.failures.append("LEGAL-FAIL: " + msg)
            else:
                if cond:
                    self.illegal_ok += 1
                else:
                    self.illegal_bad += 1
                    if len(self.failures) < 500:
                        self.failures.append("ILLEGAL-FAIL: " + msg)

    def add(self, o):
        with self.lock:
            self.orders[o["upload_no"]] = o

    def all(self):
        with self.lock:
            return list(self.orders.values())


L = Ledger()


# ---------------------------------------------------------------- 基本动作
def make_order(rng, total=None, bad_sha=False):
    """开单：幂等建单号 + 总块数 + 整包 SHA-256；同时验证同号同参回原号、异参报冲突。"""
    total = total if total is not None else rng.randint(1, 8)
    parts = [rng.randbytes(rng.randint(256, 4096)) for _ in range(total)]
    blob = b"".join(parts)
    true_sha = hashlib.sha256(blob).hexdigest()
    declared = ("0" * 64) if bad_sha else true_sha
    key = uuid.uuid4().hex
    st, raw = api("POST", "/api/orders",
                  {"idem_key": key, "total_chunks": total, "sha256": declared})
    body = jj(raw)
    L.check(st == 201 and body.get("upload_no", 0) >= 1,
            "create order failed st=%s body=%s" % (st, body))
    if st != 201:
        return None
    no = body["upload_no"]
    # 同号同参 -> 回原号
    st2, b2 = api("POST", "/api/orders",
                  {"idem_key": key, "total_chunks": total, "sha256": declared})
    b2 = jj(b2)
    L.check(st2 == 200 and b2.get("upload_no") == no
            and b2.get("created_at") == body.get("created_at"),
            "dup create same-params mismatch st=%s %s vs %s" % (st2, b2, body))
    # 同号异参 -> 冲突
    st3, _ = api("POST", "/api/orders",
                 {"idem_key": key, "total_chunks": total + 1, "sha256": declared})
    L.check(st3 == 409, "dup create diff-params expected 409 got %s" % st3, legal=False)
    st4, _ = api("POST", "/api/orders",
                 {"idem_key": key, "total_chunks": total, "sha256": "f" * 64})
    L.check(st4 == 409, "dup create diff-sha expected 409 got %s" % st4, legal=False)
    o = {"upload_no": no, "idem_key": key, "total_chunks": total, "sha256": declared,
         "size": len(blob), "status": "open", "artifact_no": None,
         "chunks": {}, "data": {i: parts[i] for i in range(total)},
         "created_at": time.time(), "bad_sha": bad_sha, "finalized_at": None}
    L.add(o)
    return o


def up_chunk(o, i):
    st, raw = api("POST", "/api/orders/%d/chunks" % o["upload_no"],
                  {"index": i, "data_b64": base64.b64encode(o["data"][i]).decode("ascii")})
    return st, jj(raw)


def do_upload(o, i):
    st, b = up_chunk(o, i)
    ok = (st == 201 and b.get("chunk_index") == i
          and b.get("sha256") == hashlib.sha256(o["data"][i]).hexdigest()
          and b.get("size") == len(o["data"][i]))
    L.check(ok, "upload chunk no=%s idx=%s st=%s body=%s" % (o["upload_no"], i, st, b))
    if st == 201:
        o["chunks"][i] = b
        return b
    return None


def reupload_check(o, i):
    """同块原样重传 -> 回原回执（逐字段相等）。"""
    st, b = up_chunk(o, i)
    L.check(st == 200 and b == o["chunks"][i],
            "reupload receipt mismatch no=%s idx=%s st=%s %s vs %s"
            % (o["upload_no"], i, st, b, o["chunks"][i]))


def conflict_check(o, i, rng):
    """异字节 -> 409 且留原块。"""
    while True:
        bad = rng.randbytes(max(1, len(o["data"][i])))
        if bad != o["data"][i]:
            break
    st, _ = api("POST", "/api/orders/%d/chunks" % o["upload_no"],
                {"index": i, "data_b64": base64.b64encode(bad).decode("ascii")})
    L.check(st == 409, "conflict chunk expected 409 got %s" % st, legal=False)
    st2, b2 = up_chunk(o, i)
    L.check(st2 == 200 and b2 == o["chunks"][i],
            "original chunk lost after conflict no=%s idx=%s" % (o["upload_no"], i))


def void_order(o):
    no = o["upload_no"]
    st, raw = api("POST", "/api/orders/%d/void" % no)
    b = jj(raw)
    L.check(st == 200 and b.get("status") == "voided",
            "void failed no=%s st=%s %s" % (no, st, b))
    o["status"] = "voided"
    # 拒收后续传块
    missing = [i for i in range(o["total_chunks"]) if i not in o["chunks"]]
    if missing:
        st2, _ = up_chunk(o, missing[0])
        L.check(st2 == 409, "voided order accepted chunk st=%s" % st2, legal=False)
    # 拒收定稿
    st3, _ = api("POST", "/api/orders/%d/finalize" % no)
    L.check(st3 == 409, "voided order finalize expected 409 got %s" % st3, legal=False)
    # 重复作废幂等
    st4, b4 = api("POST", "/api/orders/%d/void" % no)
    L.check(st4 == 200 and jj(b4).get("status") == "voided",
            "re-void failed st=%s" % st4)


def finalize_order(o):
    no = o["upload_no"]
    st, raw = api("POST", "/api/orders/%d/finalize" % no)
    b = jj(raw)
    if o["bad_sha"]:
        L.check(st == 422, "bad-sha finalize expected 422 got %s" % st, legal=False)
        return False
    ok = (st == 200 and b.get("artifact_no", 0) >= 1
          and b.get("sha256") == o["sha256"] and b.get("size") == o["size"])
    L.check(ok, "finalize failed no=%s st=%s %s" % (no, st, b))
    if st != 200:
        return False
    ano = b["artifact_no"]
    # 重提 -> 回原号
    st2, b2 = api("POST", "/api/orders/%d/finalize" % no)
    b2 = jj(b2)
    L.check(st2 == 200 and b2.get("artifact_no") == ano,
            "re-finalize mismatch %s vs %s" % (b2, b))
    # 按制品号下载原字节
    st3, raw3 = api("GET", "/api/artifacts/%d" % ano)
    got = raw3 if st3 == 200 else b""
    expect = b"".join(o["data"][i] for i in range(o["total_chunks"]))
    L.check(st3 == 200 and got == expect
            and hashlib.sha256(got).hexdigest() == o["sha256"],
            "download mismatch artifact=%s st=%s" % (ano, st3))
    o["status"] = "finalized"
    o["artifact_no"] = ano
    o["finalized_at"] = time.time()
    return True


# ---------------------------------------------------------------- 压测线程
def worker(wid):
    rng = random.Random(hash((os.getpid(), wid, time.time_ns())) & 0xFFFFFFFF)
    first = True
    while time.time() < DEADLINE - 2:
        o = make_order(rng)
        if o is None:
            time.sleep(0.2)
            continue
        no = o["upload_no"]
        if first:
            first = False
            # 非法块：空块 / 越界块号 -> 400
            st, _ = api("POST", "/api/orders/%d/chunks" % no,
                        {"index": 0, "data_b64": ""})
            L.check(st == 400, "empty chunk expected 400 got %s" % st, legal=False)
            st, _ = api("POST", "/api/orders/%d/chunks" % no,
                        {"index": o["total_chunks"],
                         "data_b64": base64.b64encode(b"x").decode("ascii")})
            L.check(st == 400, "oob chunk expected 400 got %s" % st, legal=False)
        # 约 18% 的单在中途作废
        void_at = rng.randint(0, o["total_chunks"]) if rng.random() < 0.18 else None
        idxs = list(range(o["total_chunks"]))
        rng.shuffle(idxs)                      # 乱序传块
        voided = False
        for k, i in enumerate(idxs):
            if time.time() > DEADLINE:
                break
            if void_at is not None and k >= void_at:
                void_order(o)
                voided = True
                break
            if do_upload(o, i) is None:
                break
            r = rng.random()
            if r < 0.25:
                reupload_check(o, i)
            elif r < 0.40:
                conflict_check(o, i, rng)
        if voided or o["status"] == "voided" or time.time() > DEADLINE:
            continue
        for i in range(o["total_chunks"]):     # 补齐余块
            if i not in o["chunks"]:
                if do_upload(o, i) is None:
                    break
        if all(i in o["chunks"] for i in range(o["total_chunks"])):
            finalize_order(o)
        # 偶发：故意填错整包 SHA-256 的单 -> 定稿必须 422，随后作废
        if rng.random() < 0.10:
            bo = make_order(rng, total=rng.randint(1, 3), bad_sha=True)
            if bo:
                for i in range(bo["total_chunks"]):
                    do_upload(bo, i)
                finalize_order(bo)             # 期望 422
                void_order(bo)
        time.sleep(rng.random() * 0.01)


def marathon():
    """“马拉松”在途单：切流前开单并只传部分块，跨切流、跨旧库停机，收尾时才补齐。"""
    rng = random.Random(20261209)
    orders = []
    for _ in range(MARATHON_ORDERS):
        o = make_order(rng, total=MARATHON_CHUNKS)
        if o:
            orders.append(o)
        time.sleep(0.3)
    if not orders:
        return
    interval = max(1.0, DURATION * 0.8 / (MARATHON_CHUNKS - 1))
    while time.time() < DEADLINE:
        for o in orders:
            allowed = min(MARATHON_CHUNKS - 1,
                          int((time.time() - o["created_at"]) / interval))
            missing = [i for i in range(MARATHON_CHUNKS) if i not in o["chunks"]]
            rng.shuffle(missing)
            while missing and len(o["chunks"]) < allowed:
                do_upload(o, missing.pop())
        time.sleep(0.4)
    log("马拉松在途单压线状态：%s"
        % ["#%s=%d/%d" % (o["upload_no"], len(o["chunks"]), o["total_chunks"]) for o in orders])


def cutover_trigger():
    """在 40% 时点触发切流（与网页按钮调用同一接口）。"""
    time.sleep(DURATION * CUTOVER_FRAC)
    st, raw = api("POST", "/api/cutover")
    L.cutover_trigger_at = time.time()
    log("已触发切流（等价于点击网页按钮） st=%s body=%s" % (st, raw[:160]))
    L.check(st in (200, 202), "cutover request failed st=%s" % st)


def monitor():
    while True:
        st, raw = api("GET", "/api/status")
        s = jj(raw)
        fin = sum(1 for o in L.all() if o["status"] == "finalized")
        vd = sum(1 for o in L.all() if o["status"] == "voided")
        c = s.get("cutover", {})
        log("orders=%d finalized=%d voided=%d legal_bad=%d illegal_bad=%d primary=%s cutover=%s"
            % (len(L.all()), fin, vd, L.legal_bad, L.illegal_bad,
               s.get("primary"), c.get("state")))
        time.sleep(5)


# ---------------------------------------------------------------- 收尾与对账
def drain():
    """补齐所有在途单余块并定稿下载（此时旧库容器已停）。"""
    log("进入收尾：补齐在途单并定稿（旧库已停，全部走新库）")
    for o in L.all():
        if o["status"] != "open":
            continue
        if o["bad_sha"]:
            finalize_order(o)          # 422
            void_order(o)
            continue
        for i in range(o["total_chunks"]):
            if i not in o["chunks"]:
                do_upload(o, i)
        finalize_order(o)


def verify_persistence():
    """切前回执复核：重传回原回执、重提回原号、作废单不复活。"""
    if not L.cutover_trigger_at:
        return
    pre = [o for o in L.all() if o["created_at"] < L.cutover_trigger_at]
    random.shuffle(pre)
    for o in pre[:12]:
        no = o["upload_no"]
        if o["status"] == "finalized":
            st, b = api("POST", "/api/orders/%d/finalize" % no)
            L.check(st == 200 and jj(b).get("artifact_no") == o["artifact_no"],
                    "post-cutover re-finalize mismatch no=%s" % no)
            i0 = sorted(o["chunks"])[0]
            st2, b2 = up_chunk(o, i0)
            L.check(st2 == 200 and b2 == o["chunks"][i0],
                    "post-cutover chunk receipt mismatch no=%s" % no)
            st3, raw3 = api("GET", "/api/artifacts/%d" % o["artifact_no"])
            L.check(st3 == 200 and hashlib.sha256(raw3).hexdigest() == o["sha256"],
                    "post-cutover download mismatch no=%s" % no)
        elif o["status"] == "voided":
            st, _ = api("POST", "/api/orders/%d/finalize" % no)
            L.check(st == 409, "voided order resurrected no=%s st=%s" % (no, st), legal=False)
            missing = [i for i in range(o["total_chunks"]) if i not in o["chunks"]]
            if missing:
                st2, _ = up_chunk(o, missing[0])
                L.check(st2 == 409, "voided order accepted chunk post-cutover no=%s" % no,
                        legal=False)
    log("切前回执复核完成（%d 单抽样）" % min(12, len(pre)))


def check_numbering():
    """两类编号跨库递增不碰撞：切流完成后分配的号必须大于切流前分配的号。"""
    st, raw = api("GET", "/api/status")
    s = jj(raw)
    fin_at = (s.get("cutover") or {}).get("finished_at")
    trig = L.cutover_trigger_at
    if not fin_at or not trig:
        return
    pre = [o["upload_no"] for o in L.all() if o["created_at"] < trig - 1]
    post = [o["upload_no"] for o in L.all() if o["created_at"] > fin_at + 1]
    if pre and post:
        L.check(min(post) > max(pre),
                "upload_no 跨库递增失败 pre_max=%s post_min=%s" % (max(pre), min(post)))
    pre_a = [o["artifact_no"] for o in L.all()
             if o["finalized_at"] and o["finalized_at"] < trig - 1]
    post_a = [o["artifact_no"] for o in L.all()
              if o["finalized_at"] and o["finalized_at"] > fin_at + 1]
    if pre_a and post_a:
        L.check(min(post_a) > max(pre_a),
                "artifact_no 跨库递增失败 pre_max=%s post_min=%s" % (max(pre_a), min(post_a)))
    log("编号跨库递增校验：单号 %d→%d，制品号 %d→%d"
        % (max(pre) if pre else 0, min(post) if post else 0,
           max(pre_a) if pre_a else 0, min(post_a) if post_a else 0))


def reconcile():
    orders = []
    for o in sorted(L.all(), key=lambda x: x["upload_no"]):
        orders.append({
            "upload_no": o["upload_no"], "idem_key": o["idem_key"],
            "total_chunks": o["total_chunks"], "sha256": o["sha256"],
            "status": o["status"], "artifact_no": o["artifact_no"], "size": o["size"],
            "chunks": {str(i): hashlib.sha256(o["data"][i]).hexdigest() for i in o["chunks"]},
        })
    body = {"orders": orders,
            "upload_nos": sorted(o["upload_no"] for o in L.all()),
            "artifact_nos": sorted(o["artifact_no"] for o in L.all() if o["artifact_no"])}
    st, raw = api("POST", "/api/reconcile", body)
    res = jj(raw)
    ok = st == 200 and res.get("ok") is True
    L.check(ok, "reconcile failed st=%s mismatches=%s"
            % (st, json.dumps(res.get("mismatches"), ensure_ascii=False)[:800]), legal=False)
    return res


def main():
    for _ in range(120):
        st, _ = api("GET", "/healthz")
        if st == 200:
            break
        time.sleep(1)
    else:
        log("web 未就绪，退出")
        sys.exit(1)
    log("压测开始：duration=%ss workers=%d（网页控制台可同步观察切流）" % (DURATION, WORKERS))
    threading.Thread(target=monitor, daemon=True).start()
    mt = threading.Thread(target=marathon)
    mt.start()
    tt = None
    if TRIGGER:
        tt = threading.Thread(target=cutover_trigger)
        tt.start()
    workers = [threading.Thread(target=worker, args=(i,)) for i in range(WORKERS)]
    for t in workers:
        t.start()
    for t in workers:
        t.join()
    mt.join()
    if tt:
        tt.join()
    time.sleep(1)
    drain()
    verify_persistence()
    check_numbering()
    time.sleep(1)
    res = reconcile()
    st, raw = api("GET", "/api/status")
    s = jj(raw)
    c = s.get("cutover", {})
    print("=" * 72, flush=True)
    print("切流: state=%s duration_ms=%s copied=%s replayed=%s primary=%s old_db=%s"
          % (c.get("state"), c.get("duration_ms"), c.get("copied_rows"),
             c.get("replayed_ops"), s.get("primary"),
             "reachable" if s.get("old_db_reachable") else "STOPPED"), flush=True)
    print("合法请求: ok=%d bad=%d ｜ 非法请求拦截: ok=%d bad=%d"
          % (L.legal_ok, L.legal_bad, L.illegal_ok, L.illegal_bad), flush=True)
    print("对账: ok=%s checked=%s mismatches=%d"
          % (res.get("ok"), res.get("checked"), len(res.get("mismatches", []))), flush=True)
    for f in L.failures[:50]:
        print("  " + f, flush=True)
    ok = L.legal_bad == 0 and L.illegal_bad == 0 and res.get("ok") is True
    print("RESULT: " + ("PASS ✅" if ok else "FAIL ❌"), flush=True)
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
