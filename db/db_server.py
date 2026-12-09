#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
制品仓存储库服务（旧库/新库共用同一镜像，仅角色不同）。

- 仅依赖 Python 标准库：SQLite 持久化 + 极简 JSON/HTTP 协议，可离线启动。
- 每个库是独立容器、独立进程、独立数据文件，互不可见。
- 协议：POST /exec {"statements":[{"sql":..,"params":[..]}, ...]}，单事务执行；
  二进制参数/结果以 {"__blob__": base64} 包装。
"""
import base64
import json
import os
import sqlite3
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

DB_PATH = os.environ.get("DB_PATH", "/data/storage.db")
PORT = int(os.environ.get("DB_PORT", "5001"))
ROLE = os.environ.get("DB_ROLE", "old")

SCHEMA = [
    # 上传单：upload_no 为全局递增上传单号；idem_key 为客户端幂等建单号
    """CREATE TABLE IF NOT EXISTS orders(
         upload_no    INTEGER PRIMARY KEY,
         idem_key     TEXT NOT NULL UNIQUE,
         total_chunks INTEGER NOT NULL,
         sha256       TEXT NOT NULL,
         status       TEXT NOT NULL DEFAULT 'open',   -- open / voided / finalized
         artifact_no  INTEGER,
         created_at   INTEGER NOT NULL,
         updated_at   INTEGER NOT NULL)""",
    # 分块：同一 (upload_no, chunk_index) 只认首次字节，重传幂等
    """CREATE TABLE IF NOT EXISTS chunks(
         upload_no   INTEGER NOT NULL,
         chunk_index INTEGER NOT NULL,
         data        BLOB NOT NULL,
         sha256      TEXT NOT NULL,
         size        INTEGER NOT NULL,
         received_at INTEGER NOT NULL,
         PRIMARY KEY(upload_no, chunk_index))""",
    # 定稿制品：artifact_no 为全局递增制品号，存整包原字节
    # upload_no 为来源上传单号；Pack 解包入库的制品无来源单，置 NULL
    """CREATE TABLE IF NOT EXISTS artifacts(
         artifact_no INTEGER PRIMARY KEY,
         upload_no   INTEGER UNIQUE,
         sha256      TEXT NOT NULL,
         size        INTEGER NOT NULL,
         data        BLOB NOT NULL,
         created_at  INTEGER NOT NULL)""",
    # Git 风格对象名 sha1("blob <len>\0"+data) -> 制品号，供 REF_DELTA 基准解析
    """CREATE TABLE IF NOT EXISTS artifact_names(
         name        TEXT PRIMARY KEY,
         artifact_no INTEGER NOT NULL)""",
    # Pack 解包入库记录：idem_key 幂等；同号同参重放直接回 result_json 原回执
    """CREATE TABLE IF NOT EXISTS pack_imports(
         idem_key          TEXT PRIMARY KEY,
         pack_sha256       TEXT NOT NULL,
         pack_size         INTEGER NOT NULL,
         object_count      INTEGER NOT NULL,
         max_expanded_size INTEGER NOT NULL,
         max_chain_depth   INTEGER NOT NULL,
         expanded_total    INTEGER NOT NULL,
         artifact_nos      TEXT NOT NULL,
         result_json       TEXT NOT NULL,
         created_at        INTEGER NOT NULL)""",
    # 编号发生器持久化（对账与展示用；服务内单点分配保证跨库连续）
    """CREATE TABLE IF NOT EXISTS counters(
         name  TEXT PRIMARY KEY,
         value INTEGER NOT NULL)""",
]


class Store:
    def __init__(self, path):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        self.conn = sqlite3.connect(path, check_same_thread=False)
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=NORMAL")
        for s in SCHEMA:
            self.conn.execute(s)
        self.conn.commit()
        self.lock = threading.Lock()

    def batch(self, statements):
        """在一个事务里执行多条语句；任何一条失败整体回滚。"""
        with self.lock:
            results = []
            try:
                self.conn.execute("BEGIN")
                for sql, params in statements:
                    cur = self.conn.execute(sql, params)
                    rows = [list(r) for r in cur.fetchall()] if cur.description else []
                    results.append({"rows": rows, "rowcount": cur.rowcount})
                self.conn.commit()
                return {"ok": True, "results": results}
            except Exception as e:  # 约束冲突等 -> 整体回滚并回报
                self.conn.rollback()
                return {"ok": False, "error": "%s: %s" % (type(e).__name__, e)}


STORE = None


def get_store():
    global STORE
    if STORE is None:
        STORE = Store(DB_PATH)
    return STORE


def enc(v):
    if isinstance(v, (bytes, bytearray, memoryview)):
        return {"__blob__": base64.b64encode(bytes(v)).decode("ascii")}
    return v


def dec(v):
    if isinstance(v, dict) and "__blob__" in v:
        return base64.b64decode(v["__blob__"])
    return v


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *a):
        pass

    def _json(self, code, obj):
        body = json.dumps(obj).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/health":
            self._json(200, {"ok": True, "role": ROLE})
        elif self.path == "/":
            self._json(200, {"service": "artifact-store", "role": ROLE, "db": DB_PATH})
        else:
            self._json(404, {"error": "not found"})

    def do_POST(self):
        if self.path != "/exec":
            return self._json(404, {"error": "not found"})
        try:
            n = int(self.headers.get("Content-Length") or 0)
            req = json.loads(self.rfile.read(n) or b"{}")
            statements = [
                (st["sql"], [dec(p) for p in st.get("params", [])])
                for st in req.get("statements", [])
            ]
            result = get_store().batch(statements)
            if result.get("ok"):
                for res in result["results"]:
                    res["rows"] = [[enc(v) for v in row] for row in res["rows"]]
            self._json(200, result)
        except Exception as e:
            self._json(400, {"ok": False, "error": str(e)})


def main():
    get_store()
    srv = ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
    srv.daemon_threads = True
    print("[db-%s] listening on :%d, db=%s" % (ROLE, PORT, DB_PATH), flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    main()
