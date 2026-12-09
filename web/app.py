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
import zlib
from collections import deque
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

# Pack v2 差量同步的服务端绝对上限（客户端上限参数不得越过）
MAX_PACK_BYTES = 64 * 1024 * 1024      # 包体字节上限
MAX_PACK_OBJECTS = 100000              # 单包对象数上限
MAX_EXPANDED_ABS = 256 * 1024 * 1024   # 展开总长上限的绝对上限
MAX_DEPTH_ABS = 256                    # 差量链深上限的绝对上限
MAX_EXPORT_TARGETS = 64                # 单次导出目标制品数上限
MAX_EXPORT_BYTES = 64 * 1024 * 1024    # 单次导出参与字节（目标+基准）上限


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
            ("INSERT OR IGNORE INTO artifact_names(name,artifact_no) VALUES(?,?)",
             [op["name"], op["artifact_no"]]),
            (UPSERT_COUNTER, ["artifact_no", op["artifact_no"]]),
        ]
    if t == "pack_import":
        stmts = []
        for a in op["artifacts"]:
            stmts.append(
                ("INSERT OR IGNORE INTO artifacts(artifact_no,upload_no,sha256,size,data,created_at)"
                 " VALUES(?,NULL,?,?,?,?)",
                 [a["artifact_no"], a["sha256"], a["size"], a["data"], op["ts"]]))
            stmts.append(
                ("INSERT OR IGNORE INTO artifact_names(name,artifact_no) VALUES(?,?)",
                 [a["name"], a["artifact_no"]]))
        stmts.append(
            ("INSERT OR IGNORE INTO pack_imports"
             "(idem_key,pack_sha256,pack_size,object_count,max_expanded_size,max_chain_depth,"
             "expanded_total,artifact_nos,result_json,created_at) VALUES(?,?,?,?,?,?,?,?,?,?)",
             [op["idem_key"], op["pack_sha256"], op["pack_size"], op["object_count"],
              op["max_expanded_size"], op["max_chain_depth"], op["expanded_total"],
              json.dumps(op["artifact_nos"]), op["result_json"], op["ts"]]))
        stmts.append((UPSERT_COUNTER, ["artifact_no", op["artifact_nos"][-1]]))
        return stmts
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


# ================================================================ Git Packfile v2 差量引擎
# 仅收发三种对象：blob(3) / OFS_DELTA(6) / REF_DELTA(7)；
# REF_DELTA 基准可指同包对象（按 Git 对象名）或库内已定稿制品。
OBJ_BLOB, OBJ_OFS_DELTA, OBJ_REF_DELTA = 3, 6, 7
TYPE_NAMES = {OBJ_BLOB: "blob", OBJ_OFS_DELTA: "ofs_delta", OBJ_REF_DELTA: "ref_delta"}


class PackError(Exception):
    """解包校验失败：reason 机器可读原因，offset 包内字节偏移，index 对象 0 起序号。"""

    def __init__(self, reason, msg, offset, index=None, limit=None):
        super().__init__(msg)
        self.reason = reason
        self.offset = offset
        self.index = index
        self.limit = limit

    def to_dict(self):
        d = {"error": str(self), "reason": self.reason, "offset": self.offset,
             "object_index": self.index}
        if self.limit:
            d["limit"] = self.limit
        return d


def git_name(data):
    """Git 对象名：sha1("blob <len>\\0" + data)，REF_DELTA 以此指代基准。"""
    return hashlib.sha1(b"blob %d\0" % len(data) + data).hexdigest()


# ---------------------------------------------------------------- 编码器（导出/样包共用）
def _enc_varint7(n):
    out = bytearray()
    while True:
        b = n & 0x7F
        n >>= 7
        if n:
            out.append(b | 0x80)
        else:
            out.append(b)
            return bytes(out)


def _enc_obj_header(typ, size):
    out = bytearray()
    b = (typ << 4) | (size & 0x0F)
    size >>= 4
    while size:
        out.append(b | 0x80)
        b = size & 0x7F
        size >>= 7
    out.append(b)
    return bytes(out)


def _enc_ofs(off):
    """Git OFS_DELTA 偏移编码（非普通小端 varint，含 +1 修正）。"""
    out = bytearray([off & 0x7F])
    off >>= 7
    while off:
        off -= 1
        out.append(0x80 | (off & 0x7F))
        off >>= 7
    out.reverse()
    return bytes(out)


def _enc_copy(off, size):
    cmd = 0x80
    tail = bytearray()
    for k in range(4):
        b = (off >> (8 * k)) & 0xFF
        if b:
            cmd |= 1 << k
            tail.append(b)
    for k in range(3):
        b = (size >> (8 * k)) & 0xFF
        if b:
            cmd |= 0x10 << k
            tail.append(b)
    return bytes([cmd]) + bytes(tail)


def git_delta(src, tgt):
    """生成 src->tgt 的 Git 差量指令流（拷贝 + 字面插入）。"""
    out = bytearray()
    out += _enc_varint7(len(src)) + _enc_varint7(len(tgt))
    K = 16
    index = {}
    if len(src) >= K:
        # 源很大时按步长抽样建索引：正确性不变，仅命中率下降、内存有界
        stride = 1 if len(src) <= 262144 else (len(src) // 262144 + 1)
        for i in range(0, len(src) - K + 1, stride):
            index.setdefault(src[i:i + K], i)
    lit = bytearray()

    def flush():
        nonlocal lit
        for s in range(0, len(lit), 127):
            seg = lit[s:s + 127]
            out.append(len(seg))
            out.extend(seg)
        lit = bytearray()

    i = 0
    while i < len(tgt):
        m_off = m_len = 0
        if i + K <= len(tgt):
            j = index.get(tgt[i:i + K])
            if j is not None:
                n = K
                while i + n < len(tgt) and j + n < len(src) and tgt[i + n] == src[j + n]:
                    n += 1
                m_off, m_len = j, n
        if m_len:
            flush()
            p, left = m_off, m_len
            while left:
                sz = min(left, 0xFFFFFF)
                out += _enc_copy(p, sz)
                p += sz
                left -= sz
            i += m_len
        else:
            lit.append(tgt[i])
            i += 1
            if len(lit) >= 127:
                flush()
    flush()
    return bytes(out)


def assemble_pack(entries):
    """entries: [{"typ", "data"(未压缩), "to_prev"?OFS链上一对象, "name"?REF基准20字节}]"""
    out = bytearray(b"PACK" + (2).to_bytes(4, "big") + len(entries).to_bytes(4, "big"))
    prev_start = None
    for e in entries:
        start = len(out)
        out += _enc_obj_header(e["typ"], len(e["data"]))
        if e["typ"] == OBJ_OFS_DELTA:
            out += _enc_ofs(start - prev_start)
        elif e["typ"] == OBJ_REF_DELTA:
            out += e["name"]
        out += zlib.compress(e["data"], 9)
        prev_start = start
    out += hashlib.sha1(bytes(out)).digest()
    return bytes(out)


def export_pack(datas, base_data):
    """选目标 + 可选基准制品导出不含基准的差量包。
    有基准：每个目标 = REF_DELTA(基准名)；无基准：首目标 blob，后续目标对上一目标
    链 OFS_DELTA（仅当比原样压缩更省），否则 blob。"""
    entries = []
    if base_data is not None:
        bname = bytes.fromhex(git_name(base_data))
        for d in datas:
            entries.append({"typ": OBJ_REF_DELTA, "name": bname,
                            "data": git_delta(base_data, d)})
    else:
        prev = None
        for d in datas:
            if prev is not None:
                delta = git_delta(prev, d)
                if len(zlib.compress(delta, 9)) < len(zlib.compress(d, 9)):
                    entries.append({"typ": OBJ_OFS_DELTA, "to_prev": True, "data": delta})
                    prev = d
                    continue
            entries.append({"typ": OBJ_BLOB, "data": d})
            prev = d
    return assemble_pack(entries)


# ---------------------------------------------------------------- 解码器（解包入库）
def _parse_obj_header(buf, pos, idx):
    if pos >= len(buf):
        raise PackError("truncated", "对象头截断", pos, idx)
    b = buf[pos]
    pos += 1
    typ = (b >> 4) & 7
    size = b & 0x0F
    shift = 4
    while b & 0x80:
        if pos >= len(buf):
            raise PackError("truncated", "对象头变长整数截断", pos, idx)
        b = buf[pos]
        pos += 1
        if shift > 63:
            raise PackError("bad_varint", "对象长度变长整数越界", pos - 1, idx)
        size |= (b & 0x7F) << shift
        shift += 7
    return typ, size, pos


def _parse_ofs(buf, pos, idx):
    if pos >= len(buf):
        raise PackError("truncated", "OFS_DELTA 偏移截断", pos, idx)
    b = buf[pos]
    pos += 1
    off = b & 0x7F
    n = 1
    while b & 0x80:
        if pos >= len(buf):
            raise PackError("truncated", "OFS_DELTA 偏移截断", pos, idx)
        b = buf[pos]
        pos += 1
        n += 1
        if n > 10:
            raise PackError("bad_varint", "OFS_DELTA 偏移变长整数越界", pos - 1, idx)
        off = ((off + 1) << 7) | (b & 0x7F)
    return off, pos


def _read_varint7(buf, pos, idx, what):
    val = 0
    shift = 0
    start = pos
    while True:
        if pos >= len(buf):
            raise PackError("truncated", "%s变长整数截断" % what, pos, idx)
        b = buf[pos]
        pos += 1
        if shift > 63 and (b & 0x7F):
            raise PackError("bad_varint", "%s变长整数越界" % what, start, idx)
        val |= (b & 0x7F) << shift
        if not (b & 0x80):
            return val, pos
        shift += 7
        if shift > 70:
            raise PackError("bad_varint", "%s变长整数越界" % what, start, idx)


def _inflate_capped(buf, pos, cap, idx):
    """从 pos 解压一个 zlib 流，输出硬上限 cap（超出返回 (None,None)，不多占内存）。
    返回 (解压字节, 消耗输入长度)。"""
    d = zlib.decompressobj()
    out = bytearray()
    data = memoryview(buf)[pos:]       # 零拷贝视图，避免大包多对象时 O(n²) 复制
    fed = len(data)
    try:
        while True:
            room = cap + 1 - len(out)
            if room <= 0:
                return None, None
            out += d.decompress(data, room)
            if len(out) > cap:
                return None, None
            if d.eof:
                return bytes(out), fed - len(d.unused_data)
            if d.unconsumed_tail:
                data = d.unconsumed_tail
            else:
                raise PackError("truncated", "zlib 压缩流截断", pos, idx)
    except zlib.error as e:
        raise PackError("bad_zlib", "压缩损坏：%s" % e, pos, idx)


def _apply_delta(base, delta, cap, idx, obj_off):
    """应用差量指令；输出硬上限 cap（超出返回 None）。源/目标长失配、非法指令即抛错。"""
    pos = 0
    src_size, pos = _read_varint7(delta, pos, idx, "源长")
    tgt_size, pos = _read_varint7(delta, pos, idx, "目标长")
    if src_size != len(base):
        raise PackError("size_mismatch",
                        "源长失配：声明 %d，实际基准 %d" % (src_size, len(base)), obj_off, idx)
    out = bytearray()
    while pos < len(delta):
        cmd = delta[pos]
        pos += 1
        if cmd & 0x80:
            off = size = 0
            for k in range(4):
                if cmd & (1 << k):
                    if pos >= len(delta):
                        raise PackError("truncated", "拷贝指令截断", pos, idx)
                    off |= delta[pos] << (8 * k)
                    pos += 1
            for k in range(3):
                if cmd & (0x10 << k):
                    if pos >= len(delta):
                        raise PackError("truncated", "拷贝指令截断", pos, idx)
                    size |= delta[pos] << (8 * k)
                    pos += 1
            if size == 0:
                size = 0x10000
            if off > len(base) or size > len(base) - off:
                raise PackError("bad_instruction",
                                "拷贝指令越界：偏移 %d 长度 %d，基准长 %d"
                                % (off, size, len(base)), obj_off, idx)
            out += base[off:off + size]
        elif cmd:
            if pos + cmd > len(delta):
                raise PackError("truncated", "插入指令截断", pos, idx)
            out += delta[pos:pos + cmd]
            pos += cmd
        else:
            raise PackError("bad_instruction", "非法差量指令 0x00", obj_off, idx)
        if len(out) > cap:
            return None
        if len(out) > tgt_size:
            raise PackError("size_mismatch",
                            "目标长失配：超出声明 %d" % tgt_size, obj_off, idx)
    if len(out) != tgt_size:
        raise PackError("size_mismatch",
                        "目标长失配：声明 %d，实际 %d" % (tgt_size, len(out)), obj_off, idx)
    return bytes(out)


def parse_pack(pack, max_expanded_size):
    """阶段一：结构解析 + 受限解压（内存不随畸形声明长增长）。
    返回 (objs, ref_names)；objs 按包内 0 起序号。"""
    if len(pack) < 12 + 20:
        raise PackError("truncated", "包过小：不足头部与尾部校验和", 0)
    if pack[:4] != b"PACK":
        raise PackError("bad_magic", "坏魔数：应为 'PACK'", 0)
    ver = int.from_bytes(pack[4:8], "big")
    if ver != 2:
        raise PackError("bad_version", "非 v2 版本：%d" % ver, 4)
    n = int.from_bytes(pack[8:12], "big")
    if n == 0:
        raise PackError("bad_count", "对象数为 0", 8)
    if n > MAX_PACK_OBJECTS:
        raise PackError("limit_exceeded", "对象数 %d 超上限 %d" % (n, MAX_PACK_OBJECTS),
                        8, None, "object_count")
    objs = []
    starts = set()
    ref_names = set()
    pos = 12
    # 解压总量预算：合法包 blob 合计 ≤ 展开上限、差量指令流 ≈ 其产物的 1.01 倍
    decomp_budget = 3 * max_expanded_size + 1024 * 1024
    decomp_used = 0
    for idx in range(n):
        starts.add(pos)
        obj_off = pos
        typ, size, pos = _parse_obj_header(pack, pos, idx)
        if typ not in (OBJ_BLOB, OBJ_OFS_DELTA, OBJ_REF_DELTA):
            raise PackError("bad_type",
                            "非法对象类型 %d（仅收 blob/OFS_DELTA/REF_DELTA）" % typ,
                            obj_off, idx)
        base_off = base_name = None
        if typ == OBJ_OFS_DELTA:
            off, pos = _parse_ofs(pack, pos, idx)
            base_start = obj_off - off
            if base_start == obj_off:
                raise PackError("cycle", "OFS_DELTA 偏移为 0：自引用成环", obj_off, idx)
            if base_start < 12 or base_start not in starts:
                raise PackError("bad_offset",
                                "OFS_DELTA 偏移越界：基准起点 %d 不在包内已有对象上"
                                % base_start, obj_off, idx)
            base_off = base_start
        elif typ == OBJ_REF_DELTA:
            if pos + 20 > len(pack):
                raise PackError("truncated", "REF_DELTA 基准名截断", pos, idx)
            base_name = pack[pos:pos + 20].hex()
            pos += 20
            ref_names.add(base_name)
        room = decomp_budget - decomp_used
        if size <= room:
            payload, consumed = _inflate_capped(pack, pos, size, idx)
            if payload is None:
                raise PackError("size_mismatch",
                                "对象解压长度超过声明 %d" % size, obj_off, idx)
        else:
            payload, consumed = _inflate_capped(pack, pos, room, idx)
            if payload is None:
                raise PackError("limit_exceeded", "解压输出超展开总长上限",
                                obj_off, idx, "total_size")
        decomp_used += len(payload)
        if len(payload) != size:
            raise PackError("size_mismatch",
                            "对象解压长 %d 与声明 %d 不符" % (len(payload), size),
                            obj_off, idx)
        pos += consumed
        objs.append({"typ": typ, "off": obj_off, "payload": payload,
                     "base_off": base_off, "base_name": base_name})
    if pos > len(pack) - 20:
        raise PackError("truncated", "包尾截断：对象数或内容不符", pos)
    if pos < len(pack) - 20:
        raise PackError("trailing_bytes",
                        "余字节：%d 个对象后多出 %d 字节（或对象数不符）"
                        % (n, len(pack) - 20 - pos), pos + 20)
    if hashlib.sha1(pack[:-20]).digest() != pack[-20:]:
        raise PackError("bad_checksum", "尾 SHA-1 不符（或对象数不符）", len(pack) - 20)
    return objs, ref_names


def resolve_pack(objs, max_expanded_size, max_chain_depth, repo_names):
    """阶段二：按依赖展开（Kahn 拓扑，无递归），校验链深与展开总长上限。
    repo_names: {git对象名: 制品字节}。返回 [(data, depth)] 按包内序号。"""
    n = len(objs)
    off_to_idx = {o["off"]: i for i, o in enumerate(objs)}
    resolved = [None] * n
    depths = [0] * n
    done = [False] * n
    names = {}
    waiting_ofs = {}
    waiting_ref = {}
    ready = deque()
    for i, o in enumerate(objs):
        if o["typ"] == OBJ_BLOB:
            ready.append(i)
        elif o["typ"] == OBJ_OFS_DELTA:
            waiting_ofs.setdefault(off_to_idx[o["base_off"]], []).append(i)
        elif o["base_name"] in repo_names:
            ready.append(i)
        else:
            waiting_ref.setdefault(o["base_name"], []).append(i)
    total = 0
    while ready:
        i = ready.popleft()
        if done[i]:
            continue
        o = objs[i]
        if o["typ"] == OBJ_BLOB:
            data = o["payload"]
            dep = 0
        else:
            if o["typ"] == OBJ_OFS_DELTA:
                b = off_to_idx[o["base_off"]]
                base = resolved[b]
                dep = depths[b] + 1
            elif o["base_name"] in names:
                b = names[o["base_name"]]
                base = resolved[b]
                dep = depths[b] + 1
            else:
                base = repo_names[o["base_name"]]
                dep = 1
            if dep > max_chain_depth:
                raise PackError("limit_exceeded",
                                "差量链深 %d 超上限 %d" % (dep, max_chain_depth),
                                o["off"], i, "chain_depth")
            data = _apply_delta(base, o["payload"], max_expanded_size - total, i, o["off"])
            if data is None:
                raise PackError("limit_exceeded",
                                "展开总长超上限 %d" % max_expanded_size,
                                o["off"], i, "total_size")
        total += len(data)
        if total > max_expanded_size:
            raise PackError("limit_exceeded",
                            "展开总长 %d 超上限 %d" % (total, max_expanded_size),
                            o["off"], i, "total_size")
        resolved[i] = data
        depths[i] = dep
        done[i] = True
        nm = git_name(data)
        names[nm] = i
        ready.extend(waiting_ofs.pop(i, []))
        ready.extend(waiting_ref.pop(nm, []))
    if not all(done):
        i = next(k for k in range(n) if not done[k])
        o = objs[i]
        if o["typ"] == OBJ_REF_DELTA:
            raise PackError("missing_base",
                            "缺基准：REF_DELTA 基准 %s 不在包内或已定稿制品中"
                            % o["base_name"], o["off"], i)
        raise PackError("cycle", "差量链成环", o["off"], i)
    return list(zip(resolved, depths))


# ---------------------------------------------------------------- 内置样包
_SAMPLES = None


def get_samples():
    """内置样包：差量链 / 高膨胀 / 各畸形样包。惰性构建，进程内只算一次。"""
    global _SAMPLES
    if _SAMPLES is not None:
        return _SAMPLES

    def meta(title, desc, expect, reason=None, mx=1 << 20, md=16, objects=None):
        return {"title": title, "desc": desc, "expect": expect, "reason": reason,
                "suggested_max_expanded": mx, "suggested_max_depth": md,
                "objects": objects}

    def obj_meta(datas, depths):
        return [{"sha256": hashlib.sha256(d).hexdigest(), "size": len(d), "depth": dep}
                for d, dep in zip(datas, depths)]

    samples = {}

    # 差量链样包（自包含）：blob + 3 级 OFS_DELTA 链 + 1 个指同包对象的 REF_DELTA
    v1 = b"# mirror artifact v1\n" + b"".join(
        b"line %04d: base content block\n" % i for i in range(60))
    v2 = v1.replace(b"line 0010", b"line 0010 [patched]", 1)
    v3 = v2.replace(b"line 0040", b"line 0040 [repacked]", 1)
    v4 = v3 + b"appended tail line\n"
    v5 = v4 + b"ref-variant tail\n"
    chain_datas = [v1, v2, v3, v4, v5]
    chain = assemble_pack([
        {"typ": OBJ_BLOB, "data": v1},
        {"typ": OBJ_OFS_DELTA, "to_prev": True, "data": git_delta(v1, v2)},
        {"typ": OBJ_OFS_DELTA, "to_prev": True, "data": git_delta(v2, v3)},
        {"typ": OBJ_OFS_DELTA, "to_prev": True, "data": git_delta(v3, v4)},
        {"typ": OBJ_REF_DELTA, "name": bytes.fromhex(git_name(v1)),
         "data": git_delta(v1, v5)},
    ])
    samples["chain"] = (chain, meta(
        "差量链样包", "自包含：1 个 blob + 3 级 OFS_DELTA 链 + 1 个指同包对象的 REF_DELTA，"
        "链深 3；把链深上限调到 2 以下可演示超限拒收。",
        "ok", objects=obj_meta(chain_datas, [0, 1, 2, 3, 1])))

    # 高膨胀样包：约 2MB 高可压字节，包体仅数 KB；小上限即拒收且不多占内存
    big = (b"MIRROR-SYNC-ZEROPAGE\n" * 100000)[:2 * 1024 * 1024]
    inflate = assemble_pack([{"typ": OBJ_BLOB, "data": big}])
    samples["inflate"] = (inflate, meta(
        "高膨胀样包", "包体仅数 KB，展开约 2MB。建议上限 65536 演示超限拒收（不多占内存）；"
        "上限调到 8MB 可正常入库。", "error", reason="limit_exceeded",
        mx=65536, md=4, objects=obj_meta([big], [0])))

    # 畸形样包：逐一演示一类拒收原因
    mini = assemble_pack([{"typ": OBJ_BLOB, "data": b"hello mirror\n"}])

    def with_trailer(body):
        return body + hashlib.sha1(body).digest()

    bad = {}
    bad["bad_magic"] = (b"PARK" + mini[4:], "bad_magic", "坏魔数")
    bad["bad_version"] = (mini[:4] + (3).to_bytes(4, "big") + mini[8:],
                          "bad_version", "非 v2 版本")
    bad["bad_checksum"] = (mini[:-1] + bytes([mini[-1] ^ 0xFF]),
                           "bad_checksum", "尾 SHA-1 不符")
    bad["trailing_bytes"] = (mini + b"GARBAGE!", "trailing_bytes", "尾部余字节")
    bad["bad_type"] = (with_trailer(
        b"PACK" + (2).to_bytes(4, "big") + (1).to_bytes(4, "big")
        + _enc_obj_header(5, 1) + zlib.compress(b"x")),
        "bad_type", "非法对象类型 5")
    bad["bad_varint"] = (with_trailer(
        b"PACK" + (2).to_bytes(4, "big") + (1).to_bytes(4, "big")
        + bytes([0xB0]) + b"\xff" * 12 + zlib.compress(b"q")),
        "bad_varint", "对象长度变长整数不终止")
    d0 = git_delta(b"base", b"derived")
    bad["bad_offset"] = (with_trailer(
        b"PACK" + (2).to_bytes(4, "big") + (1).to_bytes(4, "big")
        + _enc_obj_header(OBJ_OFS_DELTA, len(d0)) + _enc_ofs(5) + zlib.compress(d0)),
        "bad_offset", "首对象 OFS_DELTA 偏移指向包头之前")
    bad["cycle"] = (with_trailer(
        b"PACK" + (2).to_bytes(4, "big") + (1).to_bytes(4, "big")
        + _enc_obj_header(OBJ_OFS_DELTA, len(d0)) + _enc_ofs(0) + zlib.compress(d0)),
        "cycle", "OFS_DELTA 偏移为 0：自引用成环")
    z = bytearray(mini)
    z[13] ^= 0xFF                      # 损坏首个对象的 zlib 流首字节
    z[-20:] = hashlib.sha1(bytes(z[:-20])).digest()
    bad["bad_zlib"] = (bytes(z), "bad_zlib", "zlib 压缩流损坏")
    bad["size_mismatch"] = (with_trailer(
        b"PACK" + (2).to_bytes(4, "big") + (1).to_bytes(4, "big")
        + _enc_obj_header(OBJ_BLOB, 14) + zlib.compress(b"hello mirror\n")),
        "size_mismatch", "声明长 14 与实际解压长 13 不符")
    d_bad = _enc_varint7(15) + _enc_varint7(5) + b"\x00"
    bad["bad_instruction"] = (assemble_pack([
        {"typ": OBJ_BLOB, "data": b"base base base\n"},
        {"typ": OBJ_OFS_DELTA, "to_prev": True, "data": d_bad}]),
        "bad_instruction", "差量指令 0x00 非法")
    bad["missing_base"] = (assemble_pack([
        {"typ": OBJ_REF_DELTA, "name": hashlib.sha1(b"no-such-base").digest(),
         "data": git_delta(b"whatever", b"whatever2")}]),
        "missing_base", "REF_DELTA 基准不在包内或已定稿制品中")
    for name, (pack, reason, desc) in bad.items():
        samples[name] = (pack, meta("畸形样包：" + desc, desc, "error", reason=reason))

    _SAMPLES = samples
    return samples


def sample_list():
    return [{"name": name,
             "title": m["title"], "desc": m["desc"], "expect": m["expect"],
             "reason": m["reason"], "suggested_max_expanded": m["suggested_max_expanded"],
             "suggested_max_depth": m["suggested_max_depth"]}
            for name, (_, m) in get_samples().items()]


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
                  "sha256": sha, "size": len(data), "data": data, "ts": ts,
                  "name": git_name(data)})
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


# ---------------------------------------------------------------- Pack v2 差量同步接口
def h_pack_export(body):
    """选目标 + 可选已有基准制品号，导出不含基准的差量包（只读，不落库）。"""
    targets = body.get("targets")
    base = body.get("base")
    if not isinstance(targets, list) or not (1 <= len(targets) <= MAX_EXPORT_TARGETS):
        raise ApiError(400, "targets must be a list of 1..%d artifact numbers"
                       % MAX_EXPORT_TARGETS)
    for t in targets:
        if not isinstance(t, int) or isinstance(t, bool) or t < 1:
            raise ApiError(400, "targets must be positive artifact numbers")
    if len(set(targets)) != len(targets):
        raise ApiError(400, "targets must not contain duplicates")
    if base is not None and (not isinstance(base, int) or isinstance(base, bool) or base < 1):
        raise ApiError(400, "base must be a positive artifact number or null")
    with S.lock:
        datas = []
        for t in targets:
            rows = db_one(S.primary, "SELECT data FROM artifacts WHERE artifact_no=?", [t])
            if not rows:
                raise ApiError(404, "target artifact #%s not found" % t)
            datas.append(rows[0][0])
        base_data = None
        if base is not None:
            rows = db_one(S.primary, "SELECT data FROM artifacts WHERE artifact_no=?", [base])
            if not rows:
                raise ApiError(404, "base artifact #%s not found" % base)
            base_data = rows[0][0]
        total = sum(len(d) for d in datas) + (len(base_data) if base_data is not None else 0)
        if total > MAX_EXPORT_BYTES:
            raise ApiError(400, "export too large: %d bytes involved" % total)
        pack = export_pack(datas, base_data)
        original_total = sum(len(d) for d in datas)
        event("差量导出：目标 %s，基准 %s → 包 %d 字节（原长之和 %d）"
              % (targets, base if base is not None else "无", len(pack), original_total))
        return 200, {"pack_b64": base64.b64encode(pack).decode("ascii"),
                     "pack_sha256": hashlib.sha256(pack).hexdigest(),
                     "size": len(pack), "object_count": len(datas),
                     "targets": targets, "base": base,
                     "base_name": git_name(base_data) if base_data is not None else None,
                     "original_total": original_total,
                     "ratio": round(len(pack) / max(1, original_total), 4)}


def h_pack_import(body):
    """解包入库：整包校验（内存安全），通过后按序发连续制品号；幂等单号同参重放。"""
    key = body.get("idem_key")
    mx = body.get("max_expanded_size")
    md = body.get("max_chain_depth")
    b64 = body.get("pack_b64")
    if not isinstance(key, str) or not key or len(key) > 200:
        raise ApiError(400, "idem_key must be a non-empty string (<=200 chars)")
    if not isinstance(mx, int) or isinstance(mx, bool) or not (1 <= mx <= MAX_EXPANDED_ABS):
        raise ApiError(400, "max_expanded_size must be an int in [1,%d]" % MAX_EXPANDED_ABS)
    if not isinstance(md, int) or isinstance(md, bool) or not (0 <= md <= MAX_DEPTH_ABS):
        raise ApiError(400, "max_chain_depth must be an int in [0,%d]" % MAX_DEPTH_ABS)
    if not isinstance(b64, str):
        raise ApiError(400, "pack_b64 must be base64 string")
    try:
        pack = base64.b64decode(b64, validate=True)
    except Exception:
        raise ApiError(400, "pack_b64 is not valid base64")
    if not pack:
        raise ApiError(400, "pack must be non-empty")
    if len(pack) > MAX_PACK_BYTES:
        raise ApiError(400, "pack too large (>%d bytes)" % MAX_PACK_BYTES)
    psha = hashlib.sha256(pack).hexdigest()
    with S.lock:
        rows = db_one(S.primary, "SELECT pack_sha256,max_expanded_size,max_chain_depth,result_json"
                                 " FROM pack_imports WHERE idem_key=?", [key])
        if rows:
            p2, mx2, md2, rj = rows[0]
            if p2 == psha and mx2 == mx and md2 == md:
                # 同号同参 -> 回原号列表（幂等重放，不占新号）
                r = json.loads(rj)
                r["replayed"] = True
                return 200, r
            # 同号异参 -> 冲突
            raise ApiError(409, "idem_key conflict: same key with different params",
                           existing={"pack_sha256": p2, "max_expanded_size": mx2,
                                     "max_chain_depth": md2})
        try:
            objs, ref_names = parse_pack(pack, mx)
            repo = {}
            for nm in ref_names:
                r2 = db_one(S.primary, "SELECT a.data FROM artifact_names n"
                                       " JOIN artifacts a ON a.artifact_no=n.artifact_no"
                                       " WHERE n.name=?", [nm])
                if r2:
                    repo[nm] = r2[0][0]
            expanded = resolve_pack(objs, mx, md, repo)
        except PackError as e:
            # 整包拒收：不入库、不占号、进程存活
            event("Pack 拒收（单号 %s）：%s @偏移 %d%s"
                  % (key[:24], e, e.offset,
                     " 对象#%d" % e.index if e.index is not None else ""))
            raise ApiError(422, str(e), **e.to_dict())
        ts = now_ms()
        arts = []
        nos = []
        for data, _dep in expanded:
            ano = S.next_artifact_no + len(nos)
            nos.append(ano)
            arts.append({"artifact_no": ano, "sha256": hashlib.sha256(data).hexdigest(),
                         "size": len(data), "data": data, "name": git_name(data)})
        objects = [{"index": i, "type": TYPE_NAMES[objs[i]["typ"]], "depth": expanded[i][1],
                    "size": arts[i]["size"], "sha256": arts[i]["sha256"],
                    "artifact_no": nos[i]} for i in range(len(arts))]
        result = {"idem_key": key, "pack_sha256": psha, "pack_size": len(pack),
                  "object_count": len(arts), "expanded_total": sum(a["size"] for a in arts),
                  "max_expanded_size": mx, "max_chain_depth": md,
                  "artifact_nos": nos, "objects": objects,
                  "status": "imported", "created_at": ts}
        op = {"type": "pack_import", "ts": ts, "idem_key": key, "pack_sha256": psha,
              "pack_size": len(pack), "object_count": len(arts),
              "max_expanded_size": mx, "max_chain_depth": md,
              "expanded_total": result["expanded_total"], "artifact_nos": nos,
              "artifacts": arts, "result_json": json.dumps(result, ensure_ascii=False)}
        apply_op(op)
        S.next_artifact_no += len(nos)
        event("Pack 解包入库（单号 %s）：%d 个对象 → 制品号 %s，展开 %d 字节"
              % (key[:24], len(nos),
                 "%d..%d" % (nos[0], nos[-1]) if len(nos) > 1 else "#%d" % nos[0],
                 result["expanded_total"]))
        return 201, result


def h_recent_packs():
    with S.lock:
        rows = db_one(S.primary, "SELECT idem_key,pack_sha256,object_count,expanded_total,"
                                 "artifact_nos,max_expanded_size,max_chain_depth,created_at"
                                 " FROM pack_imports ORDER BY created_at DESC,idem_key DESC"
                                 " LIMIT 20")
        return 200, {"packs": [
            {"idem_key": r[0], "pack_sha256": r[1], "object_count": r[2],
             "expanded_total": r[3], "artifact_nos": json.loads(r[4]),
             "max_expanded_size": r[5], "max_chain_depth": r[6], "created_at": r[7]}
            for r in rows]}


def h_samples():
    return 200, {"samples": sample_list()}


def h_sample(name):
    s = get_samples().get(name)
    if not s:
        raise ApiError(404, "sample not found")
    pack, m = s
    return 200, {"name": name, "title": m["title"], "desc": m["desc"],
                 "expect": m["expect"], "reason": m["reason"],
                 "suggested_max_expanded": m["suggested_max_expanded"],
                 "suggested_max_depth": m["suggested_max_depth"],
                 "objects": m["objects"],
                 "pack_b64": base64.b64encode(pack).decode("ascii"),
                 "pack_sha256": hashlib.sha256(pack).hexdigest(),
                 "pack_size": len(pack)}


# ---------------------------------------------------------------- 切流
TABLES = {
    "orders": "upload_no,idem_key,total_chunks,sha256,status,artifact_no,created_at,updated_at",
    "chunks": "upload_no,chunk_index,data,sha256,size,received_at",
    "artifacts": "artifact_no,upload_no,sha256,size,data,created_at",
    "artifact_names": "name,artifact_no",
    "pack_imports": "idem_key,pack_sha256,pack_size,object_count,max_expanded_size,"
                    "max_chain_depth,expanded_total,artifact_nos,result_json,created_at",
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
        # Pack 解包入库逐笔对账（回执账本可附 packs / pack_artifacts）
        db_packs = {r[0]: r for r in db_one(
            p, "SELECT idem_key,artifact_nos,pack_sha256,object_count,expanded_total"
               " FROM pack_imports")}
        led_pack_keys = set()
        for lp in body.get("packs") or []:
            k = lp.get("idem_key")
            led_pack_keys.add(k)
            r = db_packs.get(k)
            if not r:
                mism.append("包 %s 库中缺失" % k)
                continue
            _, nos_json, psha, oc, et = r
            if json.loads(nos_json) != lp.get("artifact_nos"):
                mism.append("包 %s 制品号列表不一致 库=%s 回执=%s"
                            % (k, nos_json, lp.get("artifact_nos")))
            if psha != lp.get("pack_sha256"):
                mism.append("包 %s 包体SHA-256不一致" % k)
            if oc != lp.get("object_count"):
                mism.append("包 %s 对象数不一致" % k)
            if et != lp.get("expanded_total"):
                mism.append("包 %s 展开总长不一致" % k)
        if set(db_packs) != led_pack_keys:
            mism.append("包集合不一致 库-回执=%s 回执-库=%s"
                        % (sorted(set(db_packs) - led_pack_keys)[:5],
                           sorted(led_pack_keys - set(db_packs))[:5]))
        for pa in body.get("pack_artifacts") or []:
            no = pa.get("artifact_no")
            led_arts.add(no)
            a = db_arts.get(no)
            if not a:
                mism.append("制品 #%s 库中缺失" % no)
                continue
            _, up2, asha, asz, adata = a
            if up2 is not None:
                mism.append("制品 #%s 来源单号应为空（Pack 解包）" % no)
            if asha != pa.get("sha256"):
                mism.append("制品 #%s SHA-256不一致" % no)
            if asz != pa.get("size"):
                mism.append("制品 #%s 大小不一致" % no)
            if hashlib.sha256(adata).hexdigest() != pa.get("sha256"):
                mism.append("制品 #%s 库内字节SHA-256复核不一致" % no)
        db_art_nos = set(db_arts)
        if db_art_nos != led_arts:
            mism.append("制品号集合不一致 库=%s 回执=%s"
                        % (sorted(db_art_nos)[:8], sorted(led_arts)[:8]))
        if db_art_nos and (min(db_art_nos) != 1 or max(db_art_nos) != len(db_art_nos)):
            mism.append("制品号不连续（应 1..%d 连续）" % len(db_art_nos))
        result = {"state": "done", "ok": not mism, "checked": len(ledger_orders),
                  "mismatches": mism[:200],
                  "totals": {"orders": len(db_nos), "artifacts": len(db_art_nos),
                             "packs": len(db_packs),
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
        npa = db_one(p, "SELECT COUNT(*) FROM artifacts WHERE upload_no IS NULL")[0][0]
        npk = db_one(p, "SELECT COUNT(*) FROM pack_imports")[0][0]
        return 200, {
            "primary": p,
            "cutover": dict(S.cutover),
            "counters": {"next_upload_no": S.next_upload_no,
                         "next_artifact_no": S.next_artifact_no},
            "counts": {"orders": sum(by.values()), "open": by.get("open", 0),
                       "voided": by.get("voided", 0), "finalized": by.get("finalized", 0),
                       "chunks": nch, "artifacts": nar, "pack_artifacts": npa,
                       "packs": npk},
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
 .sbtn{padding:4px 10px;font-size:12px;margin:2px}
 input,textarea{background:#0b1020;color:#dbe4f5;border:1px solid #26304a;border-radius:6px;padding:6px;font-size:12px;width:92%}
 textarea{font-family:ui-monospace,monospace}
 .lbl{color:#8fa3c8;font-size:12px;margin-top:6px}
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
<h2>Pack v2 差量同步（镜像站派生制品 · 仅 blob / OFS_DELTA / REF_DELTA）</h2>
<div class="grid">
 <div class="card"><h2>① 差量导出（包内不含基准）</h2>
  <div class="lbl">目标制品号（逗号分隔，可多个）</div><input id="expt" placeholder="如 3 或 3,4,5">
  <div class="lbl">基准制品号（可空；填了则目标按 REF_DELTA 指它）</div><input id="expb" placeholder="如 1">
  <br><button onclick="doExport()">导出差量包</button>
  <div id="expres" class="mut"></div></div>
 <div class="card"><h2>② 解包入库（整包校验 · 失败不占号）</h2>
  <div class="lbl">幂等单号</div><input id="impk" placeholder="唯一单号；同号同参重放回原号列表">
  <div class="lbl">展开总长上限 / 链深上限</div>
  <input id="impx" value="1048576"><input id="impd" value="16" style="margin-top:4px">
  <div class="lbl">包（base64）</div><textarea id="impp" rows="4"></textarea>
  <br><button onclick="doImport()">解包入库</button>
  <div id="impres" class="mut"></div></div>
 <div class="card"><h2>③ 内置样包（差量链 / 高膨胀 / 畸形）</h2>
  <div id="samples">…</div><div id="sampres" class="mut"></div></div>
</div>
<h2>最近 Pack 入库</h2>
<table id="packs"><thead><tr><th>幂等单号</th><th>对象数</th><th>展开总长</th><th>制品号</th><th>上限(展开/链深)</th></tr></thead><tbody></tbody></table>
<h2>事件日志</h2><pre id="events"></pre>
<script>
let cutBusy=false;
async function doCutover(){cutBusy=true;try{await fetch('/api/cutover',{method:'POST'});}finally{cutBusy=false;tick();}}
function esc(s){return String(s).replace(/[&<>]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;'}[c]))}
function fmt(ts){return ts?new Date(ts*1000).toLocaleTimeString():'-'}
async function doExport(){
 const t=document.getElementById('expt').value.split(',').map(s=>parseInt(s.trim())).filter(x=>x>0);
 const bv=document.getElementById('expb').value.trim();
 const el=document.getElementById('expres');
 const r=await fetch('/api/packs/export',{method:'POST',headers:{'Content-Type':'application/json'},
   body:JSON.stringify({targets:t,base:bv?parseInt(bv):null})});
 const j=await r.json();
 if(r.status===200){
   el.innerHTML=`包 <b class="ok">${j.size}</b> 字节 / 目标原长之和 ${j.original_total}（${(100*j.ratio).toFixed(1)}%）· ${j.object_count} 对象 · 已填入②`;
   document.getElementById('impp').value=j.pack_b64;
   if(!document.getElementById('impk').value)document.getElementById('impk').value='exp-'+Date.now();
 }else{el.innerHTML='<span class="bad">导出失败</span> '+esc(j.error||r.status);}
}
async function doImport(){
 const body={idem_key:document.getElementById('impk').value.trim(),
   max_expanded_size:parseInt(document.getElementById('impx').value||'0'),
   max_chain_depth:parseInt(document.getElementById('impd').value||'0'),
   pack_b64:document.getElementById('impp').value.trim()};
 const r=await fetch('/api/packs',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});
 const j=await r.json();
 const el=document.getElementById('impres');
 if(r.status===201||r.status===200){
   el.innerHTML=`<span class="ok">入库 ✓（${r.status===200?'幂等重放，回原号列表':'新入库'}）</span> 制品号 ${esc(JSON.stringify(j.artifact_nos))} · 展开 ${j.expanded_total} 字节`;
 }else{
   el.innerHTML=`<span class="bad">整包拒收 ${esc(j.reason||r.status)}</span> ${esc(j.error||'')}<br>偏移 ${j.offset} · 对象序号 ${j.object_index==null?'-':j.object_index}（0 起）`;
 }
 tick();
}
async function loadSamples(){
 const r=await fetch('/api/samples');const j=await r.json();
 document.getElementById('samples').innerHTML=j.samples.map(s=>
   `<button class="sbtn" title="${esc(s.desc)}" onclick="runSample('${s.name}')">${esc(s.title)}</button>`).join('');
}
async function runSample(n){
 const r=await fetch('/api/samples/'+n);const s=await r.json();
 document.getElementById('impk').value='sample-'+n+'-'+Date.now();
 document.getElementById('impx').value=s.suggested_max_expanded;
 document.getElementById('impd').value=s.suggested_max_depth;
 document.getElementById('impp').value=s.pack_b64;
 await doImport();
 document.getElementById('sampres').textContent='样包「'+s.title+'」预期：'+(s.expect==='ok'?('入库成功（'+s.objects.length+' 对象）'):('拒收 '+s.reason))+' —— '+s.desc;
}
loadSamples();
async function tick(){
 try{
  const [s,r,o,pk]=await Promise.all([
    fetch('/api/status').then(x=>x.json()),
    fetch('/api/reconcile').then(x=>x.json()),
    fetch('/api/orders/recent').then(x=>x.json()),
    fetch('/api/packs').then(x=>x.json())]);
  render(s,r,o,pk);
 }catch(e){document.getElementById('primary').textContent='连接失败…';}
}
function render(s,r,o,pk){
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
 document.getElementById('counts').innerHTML=`开单 <b>${k.orders||0}</b>（在途 ${k.open||0} / 作废 ${k.voided||0} / 定稿 ${k.finalized||0}）<br>分块 <b>${k.chunks||0}</b> · 制品 <b>${k.artifacts||0}</b>（Pack 解 ${k.pack_artifacts||0}）· Pack 入库 <b>${k.packs||0}</b>`;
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
 if(pk&&pk.packs){
   document.querySelector('#packs tbody').innerHTML=pk.packs.map(x=>
     `<tr><td class="mut">${esc(x.idem_key.slice(0,24))}</td><td>${x.object_count}</td><td>${x.expanded_total}</td><td>${esc(JSON.stringify(x.artifact_nos))}</td><td class="mut">${x.max_expanded_size}/${x.max_chain_depth}</td></tr>`).join('');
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
                if path == "/api/packs":
                    code, obj = h_recent_packs()
                    return self._send_json(code, obj)
                if path == "/api/samples":
                    code, obj = h_samples()
                    return self._send_json(code, obj)
                m = re.fullmatch(r"/api/samples/([a-z_0-9]+)", path)
                if m:
                    code, obj = h_sample(m.group(1))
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
            if path == "/api/packs/export":
                code, obj = h_pack_export(self._read_json())
                return self._send_json(code, obj)
            if path == "/api/packs":
                code, obj = h_pack_import(self._read_json())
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
