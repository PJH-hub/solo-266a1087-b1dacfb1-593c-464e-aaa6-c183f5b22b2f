#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
制品分块仓 · 切流网页服务（仅依赖 Python 标准库，可离线启动）。

切流原理（不停写、不硬切）：
  1) 所有业务写操作都是「幂等 + 单调」的：建单/传块 = INSERT OR IGNORE，
     作废/定稿 = 带状态守卫的 UPDATE，编号由本服务单点分配并随操作落库。
  2) 切流期间：写操作照常落旧库，同时追加到内存操作日志；后台把旧库全量
     数据以 INSERT OR IGNORE 拷入新库，再按序回放操作日志；日志追平后在
     同一把锁内原子翻转主库指针，后续写全部落新库。
  3) 因此传半程的在途单不丢块、两类编号跨库连续递增不碰撞；切完后旧库
     容器可随时停掉，新库独立承载全部读写。
"""
import base64
import hashlib
import http.client
import json
import os
import re
import socket as _socket
import stat as _stat
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

OLD_DB_URL = os.environ.get("OLD_DB_URL", "http://db-old:5001")
NEW_DB_URL = os.environ.get("NEW_DB_URL", "http://db-new:5001")
OLD_DB_CONTAINER = os.environ.get("OLD_DB_CONTAINER", "db-old")
AUTO_STOP_OLD_DB = os.environ.get("AUTO_STOP_OLD_DB", "1") != "0"
DOCKER_SOCK = os.environ.get("DOCKER_SOCK", "/var/run/docker.sock")
PORT = int(os.environ.get("PORT", "8080"))
MAX_CHUNK = 32 * 1024 * 1024
MAX_TOTAL_CHUNKS = 100000


def now_ms():
    return int(time.time() * 1000)


# ---------------------------------------------------------------- DB client
class DbError(Exception):
    pass


def _enc_param(p):
    if isinstance(p, (bytes, bytearray)):
        return {"__blob__": base64.b64encode(bytes(p)).decode("ascii")}
    return p


def db_exec(target, statements, timeout=15):
    """statements: [(sql, [params...]), ...]，单事务执行，返回 [{rows,rowcount}]"""
    url = (OLD_DB_URL if target == "old" else NEW_DB_URL) + "/exec"
    payload = {"statements": [
        {"sql": sql, "params": [_enc_param(p) for p in params]}
        for sql, params in statements
    ]}
    req = urllib.request.Request(
        url, data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"}, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            resp = json.loads(r.read())
    except (urllib.error.URLError, OSError) as e:
        raise DbError("db %s unreachable: %s" % (target, e))
    if not resp.get("ok"):
        raise DbError("db %s: %s" % (target, resp.get("error", "unknown")))
    out = []
    for res in resp["results"]:
        rows = []
        for row in res["rows"]:
            rows.append([
                base64.b64decode(v["__blob__"]) if isinstance(v, dict) and "__blob__" in v else v
                for v in row
            ])
        out.append({"rows": rows, "rowcount": res["rowcount"]})
    return out


def db_one(target, sql, params=()):
    return db_exec(target, [(sql, list(params))])[0]["rows"]


# ---------------------------------------------------------------- 业务操作 -> SQL（主库执行与备库回放共用）
UPSERT_COUNTER = ("INSERT INTO counters(name,value) VALUES(?,?) "
                  "ON CONFLICT(name) DO UPDATE SET value=MAX(value,excluded.value)")


def op_statements(op):
    """把一条已接受的业务操作翻译成幂等/单调的 SQL 序列。"""
    t = op["type"]
    if t == "create":
        return [
            ("INSERT OR IGNORE INTO orders"
             "(upload_no,idem_key,total_chunks,sha256,status,artifact_no,created_at,updated_at)"
             " VALUES(?,?,?,?,'open',NULL,?,?)",
             [op["upload_no"], op["idem_key"], op["total_chunks"], op["sha256"],
              op["created_at"], op["created_at"]]),
            (UPSERT_COUNTER, ["upload_no", op["upload_no"]]),
        ]
    if t == "chunk":
        return [
            ("INSERT OR IGNORE INTO chunks(upload_no,chunk_index,data,sha256,size,received_at)"
             " VALUES(?,?,?,?,?,?)",
             [op["upload_no"], op["index"], op["data"], op["sha256"], op["size"], op["received_at"]]),
        ]
    if t == "void":
        return [
            ("UPDATE orders SET status='voided',updated_at=? WHERE upload_no=? AND status='open'",
             [op["ts"], op["upload_no"]]),
        ]
    if t == "finalize":
        return [
            ("UPDATE orders SET status='finalized',artifact_no=?,updated_at=?"
             " WHERE upload_no=? AND status='open'",
             [op["artifact_no"], op["ts"], op["upload_no"]]),
            ("INSERT OR IGNORE INTO artifacts(artifact_no,upload_no,sha256,size,data,created_at)"
             " VALUES(?,?,?,?,?,?)",
             [op["artifact_no"], op["upload_no"], op["sha256"], op["size"], op["data"], op["ts"]]),
            (UPSERT_COUNTER, ["artifact_no", op["artifact_no"]]),
        ]
    raise ValueError("bad op " + t)


# ---------------------------------------------------------------- 全局状态
class S:
    lock = threading.RLock()          # 单把大锁：保证主库读写与日志追加/翻转的原子性
    ready = False
    primary = "old"                   # 当前主库：old -> new
    migrating = False                 # 切流期间为 True（写操作追加操作日志）
    op_log = []                       # 切流期间的增量操作日志
    next_upload_no = 1                # 上传单号发生器（单点分配，跨库连续）
    next_artifact_no = 1              # 制品号发生器（单点分配，跨库连续）
    cutover = {"state": "idle", "started_at": None, "finished_at": None,
               "duration_ms": None, "copied_rows": 0, "replayed_ops": 0, "error": None}
    events = []                       # [ [ts_ms, msg], ... ]
    reconcile = None                  # 最近一次对账结果
    old_reachable = None
    new_reachable = None
    old_db_note = None


def event(msg):
    with S.lock:
        S.events.append([now_ms(), msg])
        del S.events[:-200]
    print("[event] %s" % msg, flush=True)


class ApiError(Exception):
    def __init__(self, code, msg, **extra):
        super().__init__(msg)
        self.code = code
        self.msg = msg
        self.extra = extra


def apply_op(op):
    """已校验通过的操作：落当前主库；切流期间追加操作日志供回放。须在 S.lock 内调用。"""
    db_exec(S.primary, op_statements(op))
    if S.migrating:
        S.op_log.append(op)


# ---------------------------------------------------------------- 业务接口
def h_create(body):
    key = body.get("idem_key")
    total = body.get("total_chunks")
    sha = body.get("sha256")
    if not isinstance(key, str) or not key or len(key) > 200:
        raise ApiError(400, "idem_key must be a non-empty string (<=200 chars)")
    if not isinstance(total, int) or isinstance(total, bool) or not (1 <= total <= MAX_TOTAL_CHUNKS):
        raise ApiError(400, "total_chunks must be an int in [1,%d]" % MAX_TOTAL_CHUNKS)
    if not isinstance(sha, str) or not re.fullmatch(r"[0-9a-fA-F]{64}", sha):
        raise ApiError(400, "sha256 must be 64 hex chars")
    sha = sha.lower()
    with S.lock:
        rows = db_one(S.primary, "SELECT upload_no,total_chunks,sha256,status,created_at"
                                 " FROM orders WHERE idem_key=?", [key])
        if rows:
            no2, t2, s2, st2, ca2 = rows[0]
            if t2 == total and s2 == sha:
                # 同号同参 -> 回原号（幂等）
                return 200, {"upload_no": no2, "idem_key": key, "total_chunks": t2,
                             "sha256": s2, "status": st2, "created_at": ca2}
            # 同号异参 -> 冲突
            raise ApiError(409, "idem_key conflict: same key with different params",
                           existing={"upload_no": no2, "total_chunks": t2, "sha256": s2})
        no = S.next_upload_no
        ts = now_ms()
        op = {"type": "create", "upload_no": no, "idem_key": key,
              "total_chunks": total, "sha256": sha, "created_at": ts}
        apply_op(op)
        S.next_upload_no += 1
        return 201, {"upload_no": no, "idem_key": key, "total_chunks": total,
                     "sha256": sha, "status": "open", "created_at": ts}


def h_upload_chunk(no, body):
    idx = body.get("index")
    b64 = body.get("data_b64")
    if not isinstance(idx, int) or isinstance(idx, bool):
        raise ApiError(400, "index must be an int (0-based)")
    if not isinstance(b64, str):
        raise ApiError(400, "data_b64 must be base64 string")
    try:
        data = base64.b64decode(b64, validate=True)
    except Exception:
        raise ApiError(400, "data_b64 is not valid base64")
    if len(data) == 0:
        raise ApiError(400, "chunk must be non-empty")
    if len(data) > MAX_CHUNK:
        raise ApiError(400, "chunk too large")
    with S.lock:
        orows = db_one(S.primary, "SELECT total_chunks,status FROM orders WHERE upload_no=?", [no])
        if not orows:
            raise ApiError(404, "order not found")
        total, status = orows[0]
        if idx < 0 or idx >= total:
            raise ApiError(400, "chunk index out of range [0,%d)" % total)
        ex = db_one(S.primary, "SELECT data,sha256,size,received_at FROM chunks"
                               " WHERE upload_no=? AND chunk_index=?", [no, idx])
        if ex:
            d, s, sz, ra = ex[0]
            if d == data:
                # 同块原样重传 -> 回原回执
                return 200, {"upload_no": no, "chunk_index": idx, "size": sz,
                             "sha256": s, "received_at": ra}
            # 异字节 -> 冲突，留原块
            raise ApiError(409, "chunk conflict: different bytes, original kept",
                           original={"sha256": s, "size": sz, "received_at": ra})
        if status == "voided":
            raise ApiError(409, "order voided: chunk rejected")
        if status == "finalized":
            raise ApiError(409, "order finalized: chunk rejected")
        csha = hashlib.sha256(data).hexdigest()
        ts = now_ms()
        op = {"type": "chunk", "upload_no": no, "index": idx, "data": data,
              "sha256": csha, "size": len(data), "received_at": ts}
        apply_op(op)
        return 201, {"upload_no": no, "chunk_index": idx, "size": len(data),
                     "sha256": csha, "received_at": ts}


def h_void(no):
    with S.lock:
        rows = db_one(S.primary, "SELECT status,updated_at FROM orders WHERE upload_no=?", [no])
        if not rows:
            raise ApiError(404, "order not found")
        st, ua = rows[0]
        if st == "finalized":
            raise ApiError(409, "order finalized: cannot void")
        if st == "voided":
            return 200, {"upload_no": no, "status": "voided", "updated_at": ua}
        ts = now_ms()
        apply_op({"type": "void", "upload_no": no, "ts": ts})
        return 200, {"upload_no": no, "status": "voided", "updated_at": ts}


def h_finalize(no):
    with S.lock:
        rows = db_one(S.primary, "SELECT total_chunks,sha256,status,artifact_no"
                                 " FROM orders WHERE upload_no=?", [no])
        if not rows:
            raise ApiError(404, "order not found")
        total, sha, st, art = rows[0]
        if st == "finalized":
            # 重提 -> 回原制品号
            arows = db_one(S.primary, "SELECT sha256,size FROM artifacts WHERE artifact_no=?", [art])
            return 200, {"upload_no": no, "artifact_no": art, "sha256": arows[0][0],
                         "size": arows[0][1], "status": "finalized"}
        if st == "voided":
            raise ApiError(409, "order voided: cannot finalize")
        ch = db_one(S.primary, "SELECT chunk_index,data FROM chunks"
                               " WHERE upload_no=? ORDER BY chunk_index", [no])
        if len(ch) < total:
            raise ApiError(409, "order incomplete", received=len(ch), total=total)
        data = b"".join(r[1] for r in ch)
        actual = hashlib.sha256(data).hexdigest()
        if actual != sha:
            raise ApiError(422, "sha256 mismatch", declared=sha, actual=actual)
        ano = S.next_artifact_no
        ts = now_ms()
        apply_op({"type": "finalize", "upload_no": no, "artifact_no": ano,
                  "sha256": sha, "size": len(data), "data": data, "ts": ts})
        S.next_artifact_no += 1
        return 200, {"upload_no": no, "artifact_no": ano, "sha256": sha,
                     "size": len(data), "status": "finalized"}


def h_order_info(no):
    with S.lock:
        rows = db_one(S.primary, "SELECT idem_key,total_chunks,sha256,status,artifact_no,"
                                 "created_at,updated_at FROM orders WHERE upload_no=?", [no])
        if not rows:
            raise ApiError(404, "order not found")
        key, total, sha, st, art, ca, ua = rows[0]
        rc = db_one(S.primary, "SELECT COUNT(*) FROM chunks WHERE upload_no=?", [no])[0][0]
        return 200, {"upload_no": no, "idem_key": key, "total_chunks": total, "sha256": sha,
                     "status": st, "artifact_no": art, "received_chunks": rc,
                     "created_at": ca, "updated_at": ua}


def h_artifact_info(no):
    with S.lock:
        rows = db_one(S.primary, "SELECT upload_no,sha256,size,created_at"
                                 " FROM artifacts WHERE artifact_no=?", [no])
        if not rows:
            raise ApiError(404, "artifact not found")
        up, sha, sz, ca = rows[0]
        return 200, {"artifact_no": no, "upload_no": up, "sha256": sha,
                     "size": sz, "created_at": ca}


def h_download(no):
    with S.lock:
        rows = db_one(S.primary, "SELECT data,sha256,size FROM artifacts WHERE artifact_no=?", [no])
        if not rows:
            raise ApiError(404, "artifact not found")
        data, sha, sz = rows[0]
        return (data, {"X-Artifact-Sha256": sha, "X-Artifact-Size": str(sz),
                       "Content-Disposition": 'attachment; filename="artifact-%d.bin"' % no})


# ---------------------------------------------------------------- 切流
TABLES = {
    "orders": "upload_no,idem_key,total_chunks,sha256,status,artifact_no,created_at,updated_at",
    "chunks": "upload_no,chunk_index,data,sha256,size,received_at",
    "artifacts": "artifact_no,upload_no,sha256,size,data,created_at",
    "counters": "name,value",
}


def copy_table(table, cols):
    """全量拷贝：INSERT OR IGNORE，绝不覆盖回放已写入的更新值。"""
    rows = db_one("old", "SELECT %s FROM %s" % (cols, table))
    ncol = len(cols.split(","))
    ph = "(" + ",".join(["?"] * ncol) + ")"
    if table == "counters":
        sql = UPSERT_COUNTER
    else:
        sql = "INSERT OR IGNORE INTO %s(%s) VALUES%s" % (table, cols, ph)
    for i in range(0, len(rows), 200):
        db_exec("new", [(sql, list(r)) for r in rows[i:i + 200]])
    return len(rows)


def replay_ops(ops):
    """把操作日志按序回放到新库；操作本身幂等单调，回放即收敛。"""
    for i in range(0, len(ops), 50):
        stmts = []
        for op in ops[i:i + 50]:
            stmts.extend(op_statements(op))
        db_exec("new", stmts)


def cutover_worker():
    try:
        event("切流开始：旧库 → 新库（全量拷贝 + 增量回放，写入不中断）")
        for t, cols in TABLES.items():
            n = copy_table(t, cols)
            with S.lock:
                S.cutover["copied_rows"] += n
            event("全量拷贝 %s：%d 行" % (t, n))
        with S.lock:
            S.cutover["state"] = "replaying"
        event("全量拷贝完成，开始回放增量操作日志")
        rounds = 0
        while True:
            with S.lock:
                batch, S.op_log = S.op_log, []
            if batch:
                replay_ops(batch)
                with S.lock:
                    S.cutover["replayed_ops"] += len(batch)
            with S.lock:
                if not S.op_log:
                    S.primary = "new"
                    S.migrating = False
                    S.cutover["state"] = "done"
                    S.cutover["finished_at"] = time.time()
                    S.cutover["duration_ms"] = int(
                        (S.cutover["finished_at"] - S.cutover["started_at"]) * 1000)
                    break
                rounds += 1
            if rounds >= 10:
                # 持续高并发下兜底：持锁回放最后一批并翻转（写请求仅短暂等待，不失败）
                with S.lock:
                    batch, S.op_log = S.op_log, []
                    replay_ops(batch)
                    S.cutover["replayed_ops"] += len(batch)
                    S.primary = "new"
                    S.migrating = False
                    S.cutover["state"] = "done"
                    S.cutover["finished_at"] = time.time()
                    S.cutover["duration_ms"] = int(
                        (S.cutover["finished_at"] - S.cutover["started_at"]) * 1000)
                    break
        event("切流完成：主库已切至新库，耗时 %d ms，拷贝 %d 行，回放 %d 个操作"
              % (S.cutover["duration_ms"], S.cutover["copied_rows"], S.cutover["replayed_ops"]))
    except Exception as e:
        with S.lock:
            # 切流失败：新库数据不完整，留在旧库；丢弃未回放日志（旧库仍是全量事实源）
            S.migrating = False
            S.op_log = []
            S.cutover["state"] = "error"
            S.cutover["error"] = str(e)
        event("切流失败：%s（仍为主库=旧库，可修复后重试）" % e)
        return
    threading.Thread(target=auto_stop_old_db, daemon=True).start()


def h_cutover():
    with S.lock:
        st = S.cutover["state"]
        if st in ("copying", "replaying"):
            return 200, {"ok": True, "state": st, "note": "cutover already running"}
        if st == "done":
            return 200, {"ok": True, "state": "done", "note": "cutover already done",
                         "duration_ms": S.cutover["duration_ms"]}
        S.migrating = True
        S.cutover = {"state": "copying", "started_at": time.time(), "finished_at": None,
                     "duration_ms": None, "copied_rows": 0, "replayed_ops": 0, "error": None}
        threading.Thread(target=cutover_worker, daemon=True).start()
        return 202, {"ok": True, "state": "copying"}


# ---------------------------------------------------------------- 旧库容器管理
def _is_socket(path):
    try:
        return _stat.S_ISSOCK(os.stat(path).st_mode)
    except OSError:
        return False


def docker_stop_container(name):
    class UnixConn(http.client.HTTPConnection):
        def connect(self):
            self.sock = _socket.socket(_socket.AF_UNIX, _socket.SOCK_STREAM)
            self.sock.settimeout(10)
            self.sock.connect(DOCKER_SOCK)
    c = UnixConn("localhost")
    c.request("POST", "/containers/%s/stop?t=3" % name)
    r = c.getresponse()
    r.read()
    code = r.status
    c.close()
    return code


def auto_stop_old_db():
    """切流完成后停掉旧库容器，验证新库可独立承载（可通过 AUTO_STOP_OLD_DB=0 关闭）。"""
    time.sleep(2)
    if not AUTO_STOP_OLD_DB:
        note = "AUTO_STOP_OLD_DB=0：请手动执行 docker stop %s 验证旧库独立性" % OLD_DB_CONTAINER
        with S.lock:
            S.old_db_note = note
        event(note)
        return
    if not _is_socket(DOCKER_SOCK):
        note = "未挂载 docker.sock：请手动执行 docker stop %s" % OLD_DB_CONTAINER
        with S.lock:
            S.old_db_note = note
        event(note)
        return
    try:
        code = docker_stop_container(OLD_DB_CONTAINER)
        if code in (204, 304):
            note = "旧库容器 %s 已停止；新库独立承载全部读写" % OLD_DB_CONTAINER
        else:
            note = "停止旧库容器返回 %s，请手动 docker stop %s" % (code, OLD_DB_CONTAINER)
    except Exception as e:
        note = "停止旧库容器失败：%s；请手动 docker stop %s" % (e, OLD_DB_CONTAINER)
    with S.lock:
        S.old_db_note = note
    event(note)


def probe_loop():
    while True:
        for url, attr in ((OLD_DB_URL, "old_reachable"), (NEW_DB_URL, "new_reachable")):
            try:
                with urllib.request.urlopen(url + "/health", timeout=1.5) as r:
                    ok = (r.status == 200)
            except Exception:
                ok = False
            with S.lock:
                setattr(S, attr, ok)
        time.sleep(2)


# ---------------------------------------------------------------- 对账
def h_reconcile(body):
    ledger_orders = body.get("orders") or []
    with S.lock:
        p = S.primary
        db_orders = {r[0]: r for r in db_one(
            p, "SELECT upload_no,idem_key,total_chunks,sha256,status,artifact_no FROM orders")}
        db_chunks = {}
        for r in db_one(p, "SELECT upload_no,chunk_index,sha256 FROM chunks"):
            db_chunks.setdefault(r[0], {})[r[1]] = r[2]
        db_arts = {r[0]: r for r in db_one(
            p, "SELECT artifact_no,upload_no,sha256,size,data FROM artifacts")}
        mism = []
        led_nos = set()
        led_arts = set()
        for lo in ledger_orders:
            no = lo.get("upload_no")
            led_nos.add(no)
            o = db_orders.get(no)
            if not o:
                mism.append("单 #%s 库中缺失" % no)
                continue
            _, key, total, sha, st, art = o
            if key != lo.get("idem_key"):
                mism.append("单 #%s 建单号不一致" % no)
            if total != lo.get("total_chunks"):
                mism.append("单 #%s 总块数不一致" % no)
            if sha != lo.get("sha256"):
                mism.append("单 #%s 声明SHA-256不一致" % no)
            if st != lo.get("status"):
                mism.append("单 #%s 状态不一致 库=%s 回执=%s" % (no, st, lo.get("status")))
            if (art if art is not None else None) != (lo.get("artifact_no") or None):
                mism.append("单 #%s 制品号不一致 库=%s 回执=%s" % (no, art, lo.get("artifact_no")))
            lch = {int(k): v for k, v in (lo.get("chunks") or {}).items()}
            dch = db_chunks.get(no, {})
            if set(dch) != set(lch):
                mism.append("单 #%s 块集合不一致 库=%s 回执=%s" % (no, sorted(dch), sorted(lch)))
            else:
                for i, s in lch.items():
                    if dch[i] != s:
                        mism.append("单 #%s 块%d SHA-256不一致" % (no, i))
                        break
            if lo.get("status") == "finalized" and art is not None:
                led_arts.add(art)
                a = db_arts.get(art)
                if not a:
                    mism.append("制品 #%s 库中缺失" % art)
                else:
                    _, up2, asha, asz, adata = a
                    if up2 != no:
                        mism.append("制品 #%s 归属单号不一致" % art)
                    if asha != lo.get("sha256"):
                        mism.append("制品 #%s SHA-256不一致" % art)
                    if asz != lo.get("size"):
                        mism.append("制品 #%s 大小不一致" % art)
                    if hashlib.sha256(adata).hexdigest() != lo.get("sha256"):
                        mism.append("制品 #%s 库内字节SHA-256复核不一致" % art)
        db_nos = set(db_orders)
        if db_nos != led_nos:
            mism.append("单号集合不一致 库-回执=%s 回执-库=%s"
                        % (sorted(db_nos - led_nos)[:5], sorted(led_nos - db_nos)[:5]))
        if db_nos and (min(db_nos) != 1 or max(db_nos) != len(db_nos)):
            mism.append("上传单号不连续（应 1..%d 连续）" % len(db_nos))
        db_art_nos = set(db_arts)
        if db_art_nos != led_arts:
            mism.append("制品号集合不一致 库=%s 回执=%s"
                        % (sorted(db_art_nos)[:8], sorted(led_arts)[:8]))
        if db_art_nos and (min(db_art_nos) != 1 or max(db_art_nos) != len(db_art_nos)):
            mism.append("制品号不连续（应 1..%d 连续）" % len(db_art_nos))
        result = {"state": "done", "ok": not mism, "checked": len(ledger_orders),
                  "mismatches": mism[:200],
                  "totals": {"orders": len(db_nos), "artifacts": len(db_art_nos),
                             "max_upload_no": max(db_nos) if db_nos else 0,
                             "max_artifact_no": max(db_art_nos) if db_art_nos else 0},
                  "primary": p, "finished_at": time.time()}
        S.reconcile = result
    event("对账完成：%s（逐笔核对 %d 单）" % ("逐笔一致" if result["ok"] else "存在不一致",
                                              result["checked"]))
    return 200, result


def h_status():
    with S.lock:
        p = S.primary
        by = {r[0]: r[1] for r in db_one(p, "SELECT status,COUNT(*) FROM orders GROUP BY status")}
        nch = db_one(p, "SELECT COUNT(*) FROM chunks")[0][0]
        nar = db_one(p, "SELECT COUNT(*) FROM artifacts")[0][0]
        return 200, {
            "primary": p,
            "cutover": dict(S.cutover),
            "counters": {"next_upload_no": S.next_upload_no,
                         "next_artifact_no": S.next_artifact_no},
            "counts": {"orders": sum(by.values()), "open": by.get("open", 0),
                       "voided": by.get("voided", 0), "finalized": by.get("finalized", 0),
                       "chunks": nch, "artifacts": nar},
            "old_db_reachable": S.old_reachable,
            "new_db_reachable": S.new_reachable,
            "old_db_note": S.old_db_note,
            "auto_stop_old_db": AUTO_STOP_OLD_DB,
            "events": list(reversed(S.events[-60:])),
        }


def h_recent_orders():
    with S.lock:
        p = S.primary
        rows = db_one(p, "SELECT upload_no,status,total_chunks,artifact_no,sha256"
                         " FROM orders ORDER BY upload_no DESC LIMIT 20")
        rc = {r[0]: r[1] for r in db_one(p, "SELECT upload_no,COUNT(*) FROM chunks"
                                         " GROUP BY upload_no")}
        return 200, {"orders": [
            {"upload_no": r[0], "status": r[1], "total_chunks": r[2], "artifact_no": r[3],
             "sha256": r[4], "received_chunks": rc.get(r[0], 0)} for r in rows]}


# ---------------------------------------------------------------- 页面
PAGE = """<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>制品分块仓 · 切流控制台</title>
<style>
 body{font-family:system-ui,"PingFang SC","Microsoft YaHei",sans-serif;background:#0f1420;color:#dbe4f5;margin:0;padding:24px}
 h1{font-size:20px;margin:0 0 16px} h2{font-size:13px;color:#8fa3c8;margin:0 0 8px;font-weight:600}
 .grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(250px,1fr));gap:12px;margin-bottom:16px}
 .card{background:#171e30;border:1px solid #26304a;border-radius:10px;padding:14px;min-height:86px}
 .big{font-size:22px;font-weight:700}
 .ok{color:#4ade80}.warn{color:#fbbf24}.bad{color:#f87171}.mut{color:#8fa3c8;font-size:12px}
 button{background:#2563eb;color:#fff;border:0;border-radius:8px;padding:9px 16px;font-size:14px;cursor:pointer;margin-top:8px}
 button:disabled{background:#334155;cursor:not-allowed}
 pre{background:#0b1020;border:1px solid #26304a;border-radius:10px;padding:12px;max-height:260px;overflow:auto;font-size:12px}
 table{border-collapse:collapse;width:100%;font-size:12px;background:#171e30;border:1px solid #26304a;border-radius:10px}
 td,th{border-bottom:1px solid #26304a;padding:5px 8px;text-align:left}
 .pill{display:inline-block;padding:2px 10px;border-radius:99px;font-size:13px}
 .p-old{background:#7c2d12;color:#fed7aa}.p-new{background:#14532d;color:#bbf7d0}
</style>
</head>
<body>
<h1>🗄️ 制品分块仓 · 换库切流控制台</h1>
<div class="grid">
 <div class="card"><h2>当前主库</h2><div id="primary" class="big">…</div><div id="primarysub" class="mut">全部读写指向当前主库</div></div>
 <div class="card"><h2>切流控制（不停写 · 不硬切）</h2><div id="cutstate" class="big">…</div><div id="cutinfo" class="mut"></div><br><button id="cutbtn" onclick="doCutover()">开始切流 → 新库</button></div>
 <div class="card"><h2>编号发生器（跨库递增不碰撞）</h2><div id="counters" class="big">…</div><div id="counterssub" class="mut"></div></div>
 <div class="card"><h2>库内统计</h2><div id="counts">…</div></div>
 <div class="card"><h2>旧库容器</h2><div id="olddb" class="big">…</div><div id="olddbsub" class="mut"></div></div>
 <div class="card"><h2>对账结果（库内 vs 压测回执）</h2><div id="recon" class="big">…</div><div id="reconsub" class="mut"></div></div>
</div>
<h2>最近单据</h2>
<table id="orders"><thead><tr><th>上传单号</th><th>状态</th><th>已收块/总块</th><th>制品号</th><th>SHA-256</th></tr></thead><tbody></tbody></table>
<h2>事件日志</h2><pre id="events"></pre>
<script>
let cutBusy=false;
async function doCutover(){cutBusy=true;try{await fetch('/api/cutover',{method:'POST'});}finally{cutBusy=false;tick();}}
function esc(s){return String(s).replace(/[&<>]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;'}[c]))}
function fmt(ts){return ts?new Date(ts*1000).toLocaleTimeString():'-'}
async function tick(){
 try{
  const [s,r,o]=await Promise.all([
    fetch('/api/status').then(x=>x.json()),
    fetch('/api/reconcile').then(x=>x.json()),
    fetch('/api/orders/recent').then(x=>x.json())]);
  render(s,r,o);
 }catch(e){document.getElementById('primary').textContent='连接失败…';}
}
function render(s,r,o){
 if(!s)return;
 document.getElementById('primary').innerHTML=s.primary==='new'
   ?'<span class="pill p-new">新库 db-new</span>':'<span class="pill p-old">旧库 db-old</span>';
 const c=s.cutover||{};
 const cs=document.getElementById('cutstate');
 cs.textContent={idle:'未切流',copying:'全量拷贝中…',replaying:'增量回放中…',done:'切流完成 ✓',error:'切流失败'}[c.state]||c.state;
 cs.className='big '+(c.state==='done'?'ok':(c.state==='error'?'bad':'warn'));
 document.getElementById('cutinfo').textContent=c.state==='idle'
   ?'压测进行中可随时点击切流'
   :`开始 ${fmt(c.started_at)} · 完成 ${fmt(c.finished_at)} · 切流耗时 ${c.duration_ms==null?'…':c.duration_ms+' ms'} · 拷贝 ${c.copied_rows} 行 · 回放 ${c.replayed_ops} 操作`;
 document.getElementById('cutbtn').disabled=cutBusy||c.state!=='idle';
 document.getElementById('counters').textContent=`单号 #${s.counters.next_upload_no-1} · 制品 #${s.counters.next_artifact_no-1}`;
 document.getElementById('counterssub').textContent=`下一上传单号 ${s.counters.next_upload_no} · 下一制品号 ${s.counters.next_artifact_no}（切库不清零）`;
 const k=s.counts||{};
 document.getElementById('counts').innerHTML=`开单 <b>${k.orders||0}</b>（在途 ${k.open||0} / 作废 ${k.voided||0} / 定稿 ${k.finalized||0}）<br>分块 <b>${k.chunks||0}</b> · 制品 <b>${k.artifacts||0}</b>`;
 const od=document.getElementById('olddb');
 if(s.old_db_reachable===true){od.innerHTML='<span class="warn">运行中</span>';}
 else if(s.old_db_reachable===false){od.innerHTML='<span class="ok">已停止</span>';}
 else{od.textContent='探测中…';}
 document.getElementById('olddbsub').textContent=s.old_db_note||(s.primary==='new'?'切流完成后可安全停止':'');
 const rc=document.getElementById('recon');
 if(r&&r.state==='done'){
   rc.innerHTML=r.ok?'<span class="ok">逐笔一致 ✓</span>':'<span class="bad">不一致 ✗</span>';
   let t=`逐笔核对 ${r.checked} 单 · 不匹配 ${r.mismatches.length} 笔 · 最大单号 #${r.totals.max_upload_no} · 最大制品号 #${r.totals.max_artifact_no}`;
   if(r.mismatches.length){t+=' ｜ '+r.mismatches.slice(0,3).map(esc).join('；');}
   document.getElementById('reconsub').textContent=t;
 }else{rc.textContent='等待压测端回执…';rc.className='big mut';}
 if(o&&o.orders){
   document.querySelector('#orders tbody').innerHTML=o.orders.map(x=>
     `<tr><td>#${x.upload_no}</td><td>${x.status}</td><td>${x.received_chunks}/${x.total_chunks}</td><td>${x.artifact_no==null?'-':'#'+x.artifact_no}</td><td class="mut">${esc(x.sha256.slice(0,18))}…</td></tr>`).join('');
 }
 document.getElementById('events').textContent=(s.events||[]).map(e=>`[${fmt(e[0])}] ${e[1]}`).join('\\n');
}
setInterval(tick,1000);tick();
</script>
</body>
</html>
"""


# ---------------------------------------------------------------- HTTP 路由
class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *a):
        pass

    def _send_json(self, code, obj):
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _send_bytes(self, code, data, headers=None):
        self.send_response(code)
        self.send_header("Content-Type", "application/octet-stream")
        self.send_header("Content-Length", str(len(data)))
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(data)

    def _read_json(self):
        n = int(self.headers.get("Content-Length") or 0)
        if n <= 0:
            return {}
        if n > 256 * 1024 * 1024:
            raise ApiError(413, "body too large")
        try:
            return json.loads(self.rfile.read(n))
        except Exception:
            raise ApiError(400, "invalid json body")

    def _dispatch(self, method):
        path = urlparse(self.path).path
        try:
            if method == "GET":
                if path == "/":
                    body = PAGE.encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "text/html; charset=utf-8")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return
                if path == "/healthz":
                    return self._send_json(200 if S.ready else 503, {"ok": S.ready})
                if path == "/api/status":
                    code, obj = h_status()
                    return self._send_json(code, obj)
                if path == "/api/reconcile":
                    return self._send_json(200, S.reconcile or {"state": "pending"})
                if path == "/api/orders/recent":
                    code, obj = h_recent_orders()
                    return self._send_json(code, obj)
                m = re.fullmatch(r"/api/orders/(\d+)", path)
                if m:
                    code, obj = h_order_info(int(m.group(1)))
                    return self._send_json(code, obj)
                m = re.fullmatch(r"/api/artifacts/(\d+)/info", path)
                if m:
                    code, obj = h_artifact_info(int(m.group(1)))
                    return self._send_json(code, obj)
                m = re.fullmatch(r"/api/artifacts/(\d+)", path)
                if m:
                    data, headers = h_download(int(m.group(1)))
                    return self._send_bytes(200, data, headers)
                return self._send_json(404, {"error": "not found"})
            # POST
            if path == "/api/cutover":
                code, obj = h_cutover()
                return self._send_json(code, obj)
            if path == "/api/orders":
                code, obj = h_create(self._read_json())
                return self._send_json(code, obj)
            if path == "/api/reconcile":
                code, obj = h_reconcile(self._read_json())
                return self._send_json(code, obj)
            m = re.fullmatch(r"/api/orders/(\d+)/chunks", path)
            if m:
                code, obj = h_upload_chunk(int(m.group(1)), self._read_json())
                return self._send_json(code, obj)
            m = re.fullmatch(r"/api/orders/(\d+)/void", path)
            if m:
                code, obj = h_void(int(m.group(1)))
                return self._send_json(code, obj)
            m = re.fullmatch(r"/api/orders/(\d+)/finalize", path)
            if m:
                code, obj = h_finalize(int(m.group(1)))
                return self._send_json(code, obj)
            return self._send_json(404, {"error": "not found"})
        except ApiError as e:
            try:
                self._send_json(e.code, {"error": e.msg, **e.extra})
            except Exception:
                pass
        except (BrokenPipeError, ConnectionResetError):
            pass
        except Exception as e:
            import traceback
            traceback.print_exc()
            try:
                self._send_json(500, {"error": "%s: %s" % (type(e).__name__, e)})
            except Exception:
                pass

    def do_GET(self):
        self._dispatch("GET")

    def do_POST(self):
        self._dispatch("POST")


# ---------------------------------------------------------------- 启动
def init():
    for _ in range(60):
        try:
            db_one("old", "SELECT 1")
            db_one("new", "SELECT 1")
            break
        except Exception:
            time.sleep(1)
    else:
        raise SystemExit("old/new db unreachable")
    with S.lock:
        m1 = db_one("old", "SELECT COALESCE(MAX(upload_no),0) FROM orders")[0][0]
        c1 = db_one("old", "SELECT value FROM counters WHERE name='upload_no'")
        S.next_upload_no = max(m1, c1[0][0] if c1 else 0) + 1
        m2 = db_one("old", "SELECT COALESCE(MAX(artifact_no),0) FROM artifacts")[0][0]
        c2 = db_one("old", "SELECT value FROM counters WHERE name='artifact_no'")
        S.next_artifact_no = max(m2, c2[0][0] if c2 else 0) + 1
        S.ready = True
    event("服务就绪：初始主库=旧库 db-old，下一上传单号 #%d，下一制品号 #%d"
          % (S.next_upload_no, S.next_artifact_no))


def main():
    init()
    threading.Thread(target=probe_loop, daemon=True).start()
    srv = ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
    srv.daemon_threads = True
    print("[web] console on :%d" % PORT, flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    main()
