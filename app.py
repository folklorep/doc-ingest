# -*- coding: utf-8 -*-
"""HTTP 层：上传、查状态、推送进度、检索。

接口设计上只有一个原则：**上传立刻返回，剩下的交给任务。**
    POST /documents  → 202 + job_id（不阻塞，200 页 PDF 也不会把请求挂住）
    GET  /jobs/{id}  → 轮询用
    GET  /jobs/{id}/events → SSE 推送用（进度条）

为什么选 SSE 不选 WebSocket？
    进度是单向的（服务端 → 浏览器），要过代理、要断线重连。
    SSE 天生带 Last-Event-ID，浏览器 EventSource 自动重连 —— 一行客户端代码都不用写。
    WebSocket 适合双向（聊天、协作编辑），拿来做进度条是杀鸡用牛刀。
"""
import hashlib
import json
import logging
import os
import queue
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Annotated, Optional
from uuid import uuid4

from fastapi import FastAPI, File, Header, HTTPException, UploadFile
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse

from db import Database
from publications import routes
from events import EventBus
from index import IndexManager
from parser import SUPPORTED
from worker import IngestWorker

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s | %(message)s",
)
log = logging.getLogger("ingest.api")

BASE = Path(__file__).resolve().parent
DATA = Path(os.getenv("INGEST_DATA", BASE / "data"))
DB_PATH = Path(os.getenv("INGEST_DB", DATA / "ingest.db"))
UPLOADS = Path(os.getenv("INGEST_UPLOADS", DATA / "uploads"))
WORK = Path(os.getenv("INGEST_WORK", DATA / "work"))
THREADS = int(os.getenv("INGEST_THREADS", "2"))
MAX_ATTEMPTS = int(os.getenv("INGEST_MAX_ATTEMPTS", "3"))
FAULT_RATE = float(os.getenv("INGEST_FAULT_RATE", "0"))
MAX_BYTES = int(os.getenv("INGEST_MAX_BYTES", str(50 * 1024 * 1024)))

TERMINAL = ("ready", "failed", "canceled")

def create_app(database_path=DB_PATH, uploads=UPLOADS, work_dir=WORK):
    """One lifecycle, event bus, queue, database and search index per workspace."""
    db: Database
    index: IndexManager
    worker: IngestWorker
    bus: EventBus


    @asynccontextmanager
    async def lifespan(app: FastAPI):
        for d in (uploads, work_dir):
            d.mkdir(parents=True, exist_ok=True)
        nonlocal db, index, worker, bus
        db = Database(database_path)
        index = IndexManager(db)
        index.rebuild()
        bus = EventBus()
        worker = IngestWorker(
            db, index, uploads_dir=uploads, work_dir=work_dir,
            threads=THREADS, max_attempts=MAX_ATTEMPTS, fault_rate=FAULT_RATE,
            bus=bus,
        )
        worker.start()
        log.info("启动完成 db=%s threads=%d fault=%s", database_path, THREADS, FAULT_RATE)
        try:
            yield
        finally:
            worker.stop()
            if any(thread.is_alive() for thread in worker._pool):
                log.warning("Ingestion still running, leaving worker handles open")
                db.close()
            else:
                db.close_all()


    app = FastAPI(title="文档入库服务", lifespan=lifespan)
    app.include_router(routes(lambda: db))


    # ============================================================ 上传
    @app.post("/documents", status_code=202)
    async def upload(file: Annotated[UploadFile, File()]):
        suffix = Path(file.filename or "").suffix.lower()
        if suffix not in SUPPORTED:
            raise HTTPException(415, f"不支持的格式：{suffix or '(无扩展名)'}；"
                                     f"支持 {sorted(SUPPORTED)}")

        # 边收边算哈希边落盘：不把整个文件读进内存
        tmp = uploads / f".part-{uuid4().hex}"
        digest = hashlib.sha256()
        size = 0
        try:
            with tmp.open("wb") as f:
                while True:
                    block = await file.read(1 << 20)      # 1MB
                    if not block:
                        break
                    size += len(block)
                    if size > MAX_BYTES:
                        raise HTTPException(413, f"文件超过 {MAX_BYTES // 1024 // 1024}MB 上限")
                    digest.update(block)
                    f.write(block)

            sha = digest.hexdigest()

            # 幂等：内容一样就是同一份文档，直接返回已有的那个任务
            existing = db.find_document_by_hash(sha)
            if existing:
                tmp.unlink(missing_ok=True)
                job = db.get_job_by_doc(existing["id"])
                return JSONResponse(status_code=202, content={
                    "doc_id": existing["id"],
                    "job_id": job["id"] if job else None,
                    "stage": job["stage"] if job else existing["status"],
                    "duplicate": True,
                    "message": "内容相同的文档已存在，未重复建索引",
                })

            final = uploads / f"{sha}{suffix}"
            tmp.replace(final)

            doc = db.create_document(
                doc_id=doc_id_new(), name=file.filename or f"upload{suffix}",
                sha256=sha, size_bytes=size,
            )
            job = db.create_job(job_id_new(), doc["id"], max_attempts=MAX_ATTEMPTS)
            return JSONResponse(status_code=202, content={
                "doc_id": doc["id"], "job_id": job["id"], "stage": job["stage"],
                "size_bytes": size, "duplicate": False,
            })
        except HTTPException:
            tmp.unlink(missing_ok=True)
            raise
        except Exception as e:
            tmp.unlink(missing_ok=True)
            raise HTTPException(500, f"上传失败：{e}") from e


    # ============================================================ 查询
    @app.get("/documents")
    def list_documents():
        docs = db.list_documents()
        for d in docs:
            job = db.get_job_by_doc(d["id"])
            d["job"] = _job_brief(job)
        return {"documents": docs, "count": len(docs)}


    @app.get("/documents/{doc_id}")
    def get_document(doc_id: str):
        doc = db.get_document(doc_id)
        if not doc:
            raise HTTPException(404, "文档不存在")
        doc["job"] = _job_brief(db.get_job_by_doc(doc_id))
        return doc


    @app.delete("/documents/{doc_id}")
    def delete_document(doc_id: str):
        doc = db.get_document(doc_id)
        if not doc:
            raise HTTPException(404, "文档不存在")

        job = db.get_job_by_doc(doc_id)
        if job and job["stage"] not in TERMINAL:
            db.request_cancel(job["id"])

        db.soft_delete_document(doc_id)              # 软删记录 + 硬删块
        ms = index.rebuild()
        return {"deleted": doc_id, "index_rebuild_ms": round(ms, 1),
                "chunks_indexed": index.stats()["chunks_indexed"]}


    @app.get("/jobs/{job_id}")
    def get_job(job_id: str):
        job = db.get_job(job_id)
        if not job:
            raise HTTPException(404, "任务不存在")
        job["document"] = db.get_document(job["doc_id"])
        return job


    @app.post("/jobs/{job_id}/cancel")
    def cancel_job(job_id: str):
        job = db.get_job(job_id)
        if not job:
            raise HTTPException(404, "任务不存在")
        if job["stage"] in TERMINAL:
            return {"canceled": False, "stage": job["stage"], "message": "任务已结束"}
        db.request_cancel(job_id)
        return {"canceled": True, "stage": job["stage"],
                "message": "已标记取消，将在当前阶段结束时生效"}


    # ============================================================ SSE 进度
    @app.get("/jobs/{job_id}/events")
    def job_events(job_id: str, last_event_id: Optional[str] = Header(default=None)):
        if not db.get_job(job_id):
            raise HTTPException(404, "任务不存在")

        start_seq = 0
        if last_event_id:
            try:
                start_seq = int(last_event_id)
            except ValueError:
                start_seq = 0

        # 先订阅再读快照：反过来的话，中间那一刻的状态变化会永久漏掉
        q = bus.subscribe(job_id)

        def sse(job: dict) -> str:
            payload = {
                "job_id": job_id,
                "stage": job["stage"],
                "progress": job["progress"],
                "attempts": job["attempts"],
                "error_code": job["error_code"],
                "error_msg": job["error_msg"],
                "parse_ms": job["parse_ms"],
                "chunk_ms": job["chunk_ms"],
                "index_ms": job["index_ms"],
            }
            # id 用 seq：客户端断线重连时带 Last-Event-ID，服务端只补发更新的
            return (f"id: {job['seq']}\nevent: stage\n"
                    f"data: {json.dumps(payload, ensure_ascii=False)}\n\n")

        def stream():
            last = start_seq
            try:
                job = db.get_job(job_id)           # 连接瞬间的快照
                if job and job["seq"] > last:
                    last = job["seq"]
                    yield sse(job)
                # A reconnect may have received the last stage but missed done.
                if job and job["stage"] in TERMINAL:
                    yield "event: done\ndata: {}\n\n"
                    return

                while True:
                    try:
                        job = q.get(timeout=15)
                    except queue.Empty:            # 15 秒没动静 → 心跳，防代理掐断
                        yield ": ping\n\n"
                        continue
                    if job["seq"] <= last:
                        continue
                    last = job["seq"]
                    yield sse(job)
                    if job["stage"] in TERMINAL:
                        yield "event: done\ndata: {}\n\n"
                        return
            finally:
                bus.unsubscribe(job_id, q)

        return StreamingResponse(stream(), media_type="text/event-stream",
                                 headers={"Cache-Control": "no-cache",
                                          "X-Accel-Buffering": "no"})


    # ============================================================ 索引 / 检索
    @app.post("/index/rebuild")
    def rebuild_index():
        ms = index.rebuild()
        return {"rebuild_ms": round(ms, 1), **index.stats()}


    @app.get("/search")
    def search(q: str, top_k: int = 3):
        if not q.strip():
            raise HTTPException(400, "q 不能为空")
        return {"query": q, "hits": index.search(q, top_k)}


    @app.get("/health")
    def health():
        return {
            "ok": True,
            "threads": THREADS,
            "db": str(database_path),
            "worker": {"processed": worker.processed, "alive": any(t.is_alive() for t in worker._pool)},
            "index": index.stats(),
            **db.stats(),
        }


    @app.get("/stats")
    def stats():
        rows = db.list_jobs(limit=500)
        done = [r for r in rows if r["stage"] == "ready"]
        failed = [r for r in rows if r["stage"] == "failed"]
        retried = [r for r in rows if (r["attempts"] or 0) > 1]
        avg = lambda xs, k: round(sum(x[k] or 0 for x in xs) / len(xs), 1) if xs else 0.0
        return {
            "jobs_total": len(rows),
            "ready": len(done),
            "failed": len(failed),
            "retried_jobs": len(retried),
            "avg_parse_ms": avg(done, "parse_ms"),
            "avg_chunk_ms": avg(done, "chunk_ms"),
            "avg_index_ms": avg(done, "index_ms"),
            "documents": db.stats()["documents"],
            "chunks": db.stats()["chunks"],
            "index": index.stats(),
        }


    # ============================================================ 前端
    @app.get("/")
    def home():
        return FileResponse(BASE / "static" / "index.html")


    return app


app = create_app()


# ============================================================ 小工具
def _job_brief(job):
    if not job:
        return None
    return {k: job[k] for k in
            ("id", "stage", "progress", "attempts", "error_code", "error_msg",
             "parse_ms", "chunk_ms", "index_ms")}


def doc_id_new() -> str:
    return "d_" + uuid4().hex[:12]


def job_id_new() -> str:
    return "j_" + uuid4().hex[:12]
