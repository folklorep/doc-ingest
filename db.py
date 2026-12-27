# -*- coding: utf-8 -*-
"""存储层：documents / jobs / chunks 三张表。

为什么用 SQLite 而不是"内存字典 + queue.Queue"？

    因为整个项目二的卖点是"进程崩了能续跑"。
    任务状态一旦只活在内存里，进程一死就全丢 —— 这正是项目一踩过的坑
    （会话原来放在内存字典里，服务重启对话全没了，后来迁到 SQLite）。

    所以这里的定位是：**数据库是唯一真相，内存只是缓存**。
    任何时刻 kill -9，重启后从表里读出来的状态都应该是自洽的。

并发模型（这点要能讲清楚）：

    - 每个线程一条独立连接（sqlite3 的连接默认不能跨线程用）
    - WAL 模式：读不阻塞写，写不阻塞读
    - 认领任务用 BEGIN IMMEDIATE 包住"查 + 改"，避免两个 worker 抢到同一个 job
    - busy_timeout 5s：宁可短暂等待，也不要在并发写时直接抛 "database is locked"
"""
import sqlite3
import threading
import weakref
import time
from pathlib import Path
from typing import Any, Dict, List, Optional

# 处理中会经过的四个阶段（简历上写的就是这四个）
STAGES = ("parsing", "chunking", "indexing")
TERMINAL = ("ready", "failed", "canceled")

SCHEMA = """
CREATE TABLE IF NOT EXISTS documents (
    id          TEXT PRIMARY KEY,
    name        TEXT NOT NULL,
    sha256      TEXT NOT NULL UNIQUE,   -- 幂等键：内容相同就是同一份文档
    size_bytes  INTEGER NOT NULL,
    pages       INTEGER,
    chunk_count INTEGER NOT NULL DEFAULT 0,
    status      TEXT NOT NULL DEFAULT 'pending',
    created_at  TEXT NOT NULL,
    deleted     INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS jobs (
    id               TEXT PRIMARY KEY,
    doc_id           TEXT NOT NULL,
    stage            TEXT NOT NULL,          -- pending / parsing / chunking / indexing / ready / failed / canceled
    progress         REAL NOT NULL DEFAULT 0,
    attempts         INTEGER NOT NULL DEFAULT 0,
    max_attempts     INTEGER NOT NULL DEFAULT 3,
    error_code       TEXT,
    error_msg        TEXT,
    seq              INTEGER NOT NULL DEFAULT 0,   -- 每变一次 +1，SSE 靠它判断"有没有新事件"
    cancel_requested INTEGER NOT NULL DEFAULT 0,
    restart_stage    TEXT,                   -- 崩溃续跑时从哪个阶段接着做
    next_attempt_at  REAL,                   -- 退避重试：这个时间点之前不要捞它
    parse_ms         REAL,
    chunk_ms         REAL,
    index_ms         REAL,
    t_created        TEXT NOT NULL,
    t_started        TEXT,
    t_finished       TEXT
);

CREATE TABLE IF NOT EXISTS chunks (
    doc_id  TEXT NOT NULL,
    idx     INTEGER NOT NULL,
    page    INTEGER,
    heading TEXT,
    text    TEXT NOT NULL,
    PRIMARY KEY (doc_id, idx)
);

CREATE TABLE IF NOT EXISTS publications (
    topic TEXT NOT NULL,
    revision INTEGER NOT NULL,
    doc_id TEXT NOT NULL REFERENCES documents(id),
    idx INTEGER NOT NULL,
    start_offset INTEGER NOT NULL,
    end_offset INTEGER NOT NULL,
    digest TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY(topic, revision)
);

-- Only the latest successfully validated revision needs a check record.
-- Changing ANY chunk can introduce a second occurrence on a different page.
CREATE TABLE IF NOT EXISTS metric_checks (
    topic TEXT PRIMARY KEY,
    revision INTEGER NOT NULL,
    doc_id TEXT NOT NULL,
    FOREIGN KEY(topic, revision) REFERENCES publications(topic, revision)
);
CREATE INDEX IF NOT EXISTS idx_metric_doc ON metric_checks(doc_id);
CREATE TRIGGER IF NOT EXISTS invalidate_metric_insert AFTER INSERT ON chunks
BEGIN
    DELETE FROM metric_checks WHERE doc_id = NEW.doc_id;
END;
CREATE TRIGGER IF NOT EXISTS invalidate_metric_delete AFTER DELETE ON chunks
BEGIN
    DELETE FROM metric_checks WHERE doc_id = OLD.doc_id;
END;
CREATE TRIGGER IF NOT EXISTS invalidate_metric_update AFTER UPDATE ON chunks
BEGIN
    DELETE FROM metric_checks WHERE doc_id IN (OLD.doc_id, NEW.doc_id);
END;

CREATE INDEX IF NOT EXISTS idx_jobs_stage ON jobs(stage, next_attempt_at);
CREATE INDEX IF NOT EXISTS idx_chunks_doc ON chunks(doc_id);
"""


def _now_iso() -> str:
    return time.strftime("%Y-%m-%d %H:%M:%S", time.localtime())


class _Connection(sqlite3.Connection):
    """Weak-referenceable connection so dead workers need not stay registered."""


class Database:
    """一个极简的 DAO。方法名尽量用业务语言（claim / finish），不用 SQL 语言。"""

    def __init__(self, path: str | Path):
        self.path = str(path)
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        self._local = threading.local()
        self._registry = weakref.WeakSet()
        self._registry_lock = threading.Lock()
        with self._conn() as conn:          # 建表只需要一次
            conn.executescript(SCHEMA)

    # ---------------------------------------------------------------- 连接
    def _conn(self) -> sqlite3.Connection:
        conn = getattr(self._local, "conn", None)
        if conn is None:
            # Queries stay thread-local. Only the final shutdown may close a
            # different thread's idle handle after all requests and jobs drain.
            conn = sqlite3.connect(self.path, timeout=5.0, isolation_level=None,
                                   factory=_Connection, check_same_thread=False)
            with self._registry_lock:
                self._registry.add(conn)
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=NORMAL")
            conn.execute("PRAGMA busy_timeout=5000")
            self._local.conn = conn
        return conn

    def close_all(self) -> None:
        """Call only after shutting down request processing and all workers."""
        with self._registry_lock:
            for handle in list(self._registry):
                handle.close()
            self._registry.clear()
            self._local = threading.local()

    def close(self) -> None:
        conn = getattr(self._local, "conn", None)
        if conn is not None:
            conn.close()
            self._local.conn = None

    # ---------------------------------------------------------------- documents
    def create_document(self, doc_id: str, name: str, sha256: str,
                        size_bytes: int, pages: Optional[int] = None) -> Dict[str, Any]:
        self._conn().execute(
            "INSERT INTO documents(id,name,sha256,size_bytes,pages,status,created_at) "
            "VALUES(?,?,?,?,?, 'pending', ?)",
            (doc_id, name, sha256, size_bytes, pages, _now_iso()),
        )
        return self.get_document(doc_id)

    def find_document_by_hash(self, sha256: str) -> Optional[Dict[str, Any]]:
        row = self._conn().execute(
            "SELECT * FROM documents WHERE sha256=? AND deleted=0", (sha256,)
        ).fetchone()
        return dict(row) if row else None

    def get_document(self, doc_id: str) -> Optional[Dict[str, Any]]:
        row = self._conn().execute(
            "SELECT * FROM documents WHERE id=?", (doc_id,)
        ).fetchone()
        return dict(row) if row else None

    def list_documents(self) -> List[Dict[str, Any]]:
        rows = self._conn().execute(
            "SELECT * FROM documents WHERE deleted=0 ORDER BY created_at DESC"
        ).fetchall()
        return [dict(r) for r in rows]

    def update_document(self, doc_id: str, **fields) -> None:
        if not fields:
            return
        cols = ", ".join(f"{k}=?" for k in fields)
        self._conn().execute(
            f"UPDATE documents SET {cols} WHERE id=?", (*fields.values(), doc_id)
        )

    def soft_delete_document(self, doc_id: str) -> bool:
        cur = self._conn().execute(
            "UPDATE documents SET deleted=1, status='deleted' WHERE id=?", (doc_id,)
        )
        self._conn().execute("DELETE FROM chunks WHERE doc_id=?", (doc_id,))
        return cur.rowcount > 0

    # ---------------------------------------------------------------- jobs
    def create_job(self, job_id: str, doc_id: str, max_attempts: int = 3) -> Dict[str, Any]:
        self._conn().execute(
            "INSERT INTO jobs(id,doc_id,stage,max_attempts,t_created) "
            "VALUES(?,?, 'pending', ?, ?)",
            (job_id, doc_id, max_attempts, _now_iso()),
        )
        return self.get_job(job_id)

    def get_job(self, job_id: str) -> Optional[Dict[str, Any]]:
        row = self._conn().execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
        return dict(row) if row else None

    def get_job_by_doc(self, doc_id: str) -> Optional[Dict[str, Any]]:
        row = self._conn().execute(
            "SELECT * FROM jobs WHERE doc_id=? ORDER BY t_created DESC LIMIT 1", (doc_id,)
        ).fetchone()
        return dict(row) if row else None

    def list_jobs(self, limit: int = 50) -> List[Dict[str, Any]]:
        rows = self._conn().execute(
            "SELECT * FROM jobs ORDER BY t_created DESC LIMIT ?", (limit,)
        ).fetchall()
        return [dict(r) for r in rows]

    def claim_next_job(self, now: Optional[float] = None) -> Optional[Dict[str, Any]]:
        """认领一个 pending 任务，并把它推进到"入口阶段"。

        入口阶段 = restart_stage（崩溃续跑）或 parsing（正常首跑）。
        "查 + 改"必须在一个事务里，否则两个 worker 会抢到同一条。
        """
        now = time.time() if now is None else now
        conn = self._conn()
        conn.execute("BEGIN IMMEDIATE")
        try:
            row = conn.execute(
                "SELECT * FROM jobs WHERE stage='pending' "
                "AND (next_attempt_at IS NULL OR next_attempt_at<=?) "
                "ORDER BY t_created LIMIT 1",
                (now,),
            ).fetchone()
            if row is None:
                conn.execute("COMMIT")
                return None

            entry = row["restart_stage"] or "parsing"
            conn.execute(
                "UPDATE jobs SET stage=?, attempts=attempts+1, restart_stage=NULL, "
                "seq=seq+1, next_attempt_at=NULL, t_started=COALESCE(t_started, ?) "
                "WHERE id=?",
                (entry, _now_iso(), row["id"]),
            )
            conn.execute("COMMIT")
        except Exception:
            conn.execute("ROLLBACK")
            raise
        return self.get_job(row["id"])

    def set_stage(self, job_id: str, stage: str, progress: float) -> None:
        self._conn().execute(
            "UPDATE jobs SET stage=?, progress=?, seq=seq+1 WHERE id=?",
            (stage, progress, job_id),
        )

    def add_timing(self, job_id: str, field: str, ms: float) -> None:
        assert field in ("parse_ms", "chunk_ms", "index_ms"), field
        self._conn().execute(
            f"UPDATE jobs SET {field}=? WHERE id=?", (round(ms, 1), job_id)
        )

    def finish_job(self, job_id: str) -> None:
        self._conn().execute(
            "UPDATE jobs SET stage='ready', progress=1.0, seq=seq+1, "
            "t_finished=?, error_code=NULL, error_msg=NULL WHERE id=?",
            (_now_iso(), job_id),
        )

    def fail_job(self, job_id: str, code: str, msg: str) -> None:
        self._conn().execute(
            "UPDATE jobs SET stage='failed', seq=seq+1, error_code=?, error_msg=?, "
            "t_finished=? WHERE id=?",
            (code, msg[:500], _now_iso(), job_id),
        )

    def cancel_job(self, job_id: str) -> None:
        self._conn().execute(
            "UPDATE jobs SET stage='canceled', seq=seq+1, t_finished=? WHERE id=?",
            (_now_iso(), job_id),
        )

    def schedule_retry(self, job_id: str, delay_s: float, code: str, msg: str) -> None:
        self._conn().execute(
            "UPDATE jobs SET stage='pending', progress=0.0, next_attempt_at=?, "
            "error_code=?, error_msg=?, seq=seq+1 WHERE id=?",
            (time.time() + delay_s, code, msg[:500], job_id),
        )

    def request_cancel(self, job_id: str) -> bool:
        cur = self._conn().execute(
            "UPDATE jobs SET cancel_requested=1, seq=seq+1 WHERE id=? AND stage NOT IN "
            "('ready','failed','canceled')",
            (job_id,),
        )
        return cur.rowcount > 0

    def resume_interrupted(self) -> int:
        """服务启动时调用：把"卡在处理中"的任务打回 pending，并记住从哪一步续。

        注意：**不增加 attempts**。进程崩溃不是业务的错，不该消耗重试次数。
        这是"崩溃续跑"和"失败重试"两件事的分界线。
        """
        cur = self._conn().execute(
            "UPDATE jobs SET restart_stage=stage, stage='pending', progress=0.0, seq=seq+1 "
            "WHERE stage IN ('parsing','chunking','indexing')"
        )
        return cur.rowcount

    # ---------------------------------------------------------------- chunks
    def clear_chunks(self, doc_id: str) -> int:
        cur = self._conn().execute("DELETE FROM chunks WHERE doc_id=?", (doc_id,))
        return cur.rowcount

    def add_chunks(self, doc_id: str, chunks: List[Dict[str, Any]]) -> int:
        rows = [
            (doc_id, c.get("index", i), c.get("page"), c.get("heading", ""), c["text"])
            for i, c in enumerate(chunks)
        ]
        self._conn().executemany(
            "INSERT OR REPLACE INTO chunks(doc_id,idx,page,heading,text) VALUES(?,?,?,?,?)",
            rows,
        )
        return len(rows)

    def all_chunks(self) -> List[Dict[str, Any]]:
        rows = self._conn().execute(
            "SELECT c.doc_id, c.idx, c.page, c.heading, c.text, d.name "
            "FROM chunks c JOIN documents d ON d.id=c.doc_id "
            "WHERE d.deleted=0 ORDER BY c.doc_id, c.idx"
        ).fetchall()
        return [dict(r) for r in rows]

    def count_chunks(self) -> int:
        return self._conn().execute("SELECT COUNT(*) AS n FROM chunks").fetchone()["n"]

    # ---------------------------------------------------------------- 统计
    def stats(self) -> Dict[str, Any]:
        c = self._conn()
        by_stage = {
            r["stage"]: r["n"]
            for r in c.execute("SELECT stage, COUNT(*) AS n FROM jobs GROUP BY stage")
        }
        return {
            "documents": c.execute(
                "SELECT COUNT(*) AS n FROM documents WHERE deleted=0").fetchone()["n"],
            "chunks": self.count_chunks(),
            "jobs_by_stage": by_stage,
        }
