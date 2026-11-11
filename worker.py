# -*- coding: utf-8 -*-
"""worker：把 pending 任务推进过四个阶段。

四个阶段（简历上写的就是这四个）：

    parsing   解析   文件 → 带页码的 Markdown（落盘成中间产物）
    chunking  切分   Markdown → 块（先删旧块再写，重跑不翻倍）
    indexing  索引   全量重建内存索引
    ready     完成   （终态，不是阶段）

三个关键设计：

  ① **崩溃续跑 ≠ 失败重试**（两套计数，别混）
     - 进程崩了：restart_stage 记着断在哪，重启从那一阶段接着做，**不消耗 attempts**
     - 业务失败：attempts+1，指数退避后重试，超过 max_attempts 才判 failed

  ② **退避不占线程**
     失败重试不是 sleep 在 worker 里（那会堵住其他任务），
     而是把 next_attempt_at 写进库，worker 只捞"到点了"的任务。

  ③ **每阶段内部幂等靠"先删后写"**
     粒度是"整段重做"：宁可重跑一个阶段，也不维护半个索引的中间状态。
     粗一点，但不会出现"一半新块一半旧块"这种最难查的错。
"""
import logging
import threading
import time
from pathlib import Path
from typing import Any, Dict, Optional

from parser import FileParser, IngestError

log = logging.getLogger("ingest.worker")

TERMINAL = ("ready", "failed", "canceled")


class IngestWorker:
    """线程池 + 数据库任务队列。

    依赖全部从外面传进来（db / index / parser），
    所以测试里可以塞一个"必然失败的假解析器"，不用真 PDF、不碰网络。
    """

    def __init__(self, db, index, uploads_dir, work_dir,
                 parser=None, threads: int = 2, max_attempts: int = 3,
                 poll_s: float = 0.05, fault_rate: float = 0.0,
                 retry_base_s: float = 0.5, bus=None):
        self.db = db
        self.index = index
        self.bus = bus                            # 事件总线（可为 None，测试里不关心推送）
        self.uploads_dir = Path(uploads_dir)
        self.work_dir = Path(work_dir)
        self.work_dir.mkdir(parents=True, exist_ok=True)
        self.parser = parser or FileParser()
        self.threads = max(1, int(threads))
        self.max_attempts = max_attempts
        self.poll_s = poll_s
        self.fault_rate = float(fault_rate)      # 仅基准测试用：注入随机故障
        self.retry_base_s = retry_base_s         # 退避基数：0.5 → 1 → 2

        self._stop = threading.Event()
        self._pool: list = []
        self.processed = 0

    # ---------------------------------------------------------------- 生命周期
    def start(self) -> int:
        resumed = self.db.resume_interrupted()
        if resumed:
            log.info("发现 %d 个未完成任务，从断点阶段续跑", resumed)
        for i in range(self.threads):
            t = threading.Thread(target=self._loop, name=f"ingest-{i}", daemon=True)
            t.start()
            self._pool.append(t)
        return resumed

    def stop(self, timeout: float = 5.0) -> None:
        self._stop.set()
        for t in self._pool:
            t.join(timeout=timeout)

    # ---------------------------------------------------------------- 主循环
    def _loop(self) -> None:
        while not self._stop.is_set():
            job = None
            try:
                job = self.db.claim_next_job()
            except Exception:                     # 抢任务失败不该让线程死掉
                log.exception("认领任务失败")
            if job is None:
                self._stop.wait(self.poll_s)
                continue
            self._emit(job["id"])                 # 认领瞬间就让前端看到 parsing
            try:
                self.process_one(job)
            except Exception:
                log.exception("处理任务时未捕获的异常 job=%s", job.get("id"))

    def run_until_idle(self, timeout: float = 30.0) -> int:
        """同步把当前所有 pending 任务跑完（测试和 bench 用）。"""
        deadline = time.time() + timeout
        done = 0
        while time.time() < deadline:
            job = self.db.claim_next_job()
            if job is None:
                break
            self._emit(job["id"])
            self.process_one(job)
            done += 1
        return done

    # ---------------------------------------------------------------- 事件
    def _emit(self, job_id) -> None:
        """把最新的任务快照推给订阅者（SSE 的连接）。

        注意：推的是"整条任务快照"而不是"增量字段"。
        因为 state 很小，快照让订阅端无状态 —— 断线重连后拿一条就能对齐。
        """
        if self.bus is None:
            return
        job = self.db.get_job(job_id)
        if job:
            self.bus.publish(job_id, job)

    # ---------------------------------------------------------------- 单个任务
    def process_one(self, job: Dict[str, Any]) -> None:
        job_id = job["id"]
        doc = self.db.get_document(job["doc_id"])
        if doc is None:
            self.db.fail_job(job_id, "DOC_MISSING", "文档记录不存在")
            return

        src = self.uploads_dir / (doc["sha256"] + Path(doc["name"]).suffix.lower())
        md_path = self.work_dir / f"{doc['id']}.md"

        stage = job["stage"]                     # 入口阶段：restart_stage 或 parsing

        # 续跑时如果中间产物不在（比如换了机器），退回 parsing 重做
        if stage in ("chunking", "indexing") and not md_path.exists():
            log.warning("job=%s 缺中间产物，退回 parsing", job_id)
            stage = "parsing"

        try:
            if stage == "parsing":
                stage = self._stage_parse(job_id, doc, src, md_path, stage)

            if stage == "chunking":
                if self._canceled(job_id):
                    return
                stage = self._stage_chunk(job_id, doc, md_path, stage)

            if stage == "indexing":
                if self._canceled(job_id):
                    return
                self._stage_index(job_id, doc)

        except IngestError as e:
            self._handle_failure(job, e.code, str(e), retryable=e.retryable)
        except Exception as e:                   # 未预期异常：当成可重试
            log.exception("job=%s 未预期异常", job_id)
            self._handle_failure(job, "UNEXPECTED", f"{type(e).__name__}: {e}",
                                 retryable=True)
        finally:
            self.processed += 1

    # ---------------------------------------------------------------- 三个阶段
    def _stage_parse(self, job_id, doc, src, md_path, stage) -> str:
        t0 = time.perf_counter()
        if not src.exists():
            raise IngestError("原始文件不见了")
        parsed = self.parser.parse(src)
        self._maybe_fault("parsing")
        md_path.write_text(parsed.markdown, encoding="utf-8")
        ms = (time.perf_counter() - t0) * 1000

        self.db.add_timing(job_id, "parse_ms", ms)
        self.db.update_document(doc["id"], pages=parsed.page_count, status="parsing")
        self.db.set_stage(job_id, "chunking", 0.4)
        self._emit(job_id)
        log.info("job=%s parsing 完成 %d 页 %.0fms", job_id, parsed.page_count, ms)
        return "chunking"

    def _stage_chunk(self, job_id, doc, md_path, stage) -> str:
        t0 = time.perf_counter()
        markdown = md_path.read_text(encoding="utf-8")
        chunks = self.parser.chunk(markdown, doc["name"])
        self._maybe_fault("chunking")

        # 先删后写：重跑这一阶段不会出现"旧块 + 新块"两份
        self.db.clear_chunks(doc["id"])
        self.db.add_chunks(doc["id"], chunks)
        ms = (time.perf_counter() - t0) * 1000

        self.db.add_timing(job_id, "chunk_ms", ms)
        self.db.update_document(doc["id"], chunk_count=len(chunks), status="chunking")
        self.db.set_stage(job_id, "indexing", 0.75)
        self._emit(job_id)
        log.info("job=%s chunking 完成 %d 块 %.0fms", job_id, len(chunks), ms)
        return "indexing"

    def _stage_index(self, job_id, doc) -> None:
        t0 = time.perf_counter()
        ms = self.index.rebuild()                # 全量重建（含重建耗时）
        self._maybe_fault("indexing")
        self.db.add_timing(job_id, "index_ms", (time.perf_counter() - t0) * 1000)
        self.db.update_document(doc["id"], status="ready")
        self.db.finish_job(job_id)
        self._emit(job_id)
        log.info("job=%s indexing 完成 重建 %.0fms", job_id, ms)

    # ---------------------------------------------------------------- 失败 / 取消
    def _handle_failure(self, job, code, msg, retryable: bool) -> None:
        job_id = job["id"]
        attempts = job["attempts"]               # 认领时已经 +1
        if retryable and attempts < job["max_attempts"]:
            delay = self.retry_base_s * (2 ** (attempts - 1))  # 0.5s → 1s → 2s
            self.db.schedule_retry(job_id, delay, code, msg)
            self._emit(job_id)
            log.warning("job=%s 第 %d 次失败(%s)，%.1fs 后重试", job_id, attempts, code, delay)
        else:
            self.db.fail_job(job_id, code, msg)
            self._emit(job_id)
            doc = self.db.get_document(job["doc_id"])
            if doc:
                self.db.update_document(doc["id"], status="failed")
            log.error("job=%s 最终失败(%s)：%s", job_id, code, msg)

    def _canceled(self, job_id) -> bool:
        job = self.db.get_job(job_id)
        if job and job["cancel_requested"]:
            self.db.cancel_job(job_id)
            self._emit(job_id)
            doc = self.db.get_document(job["doc_id"])
            if doc:
                self.db.update_document(doc["id"], status="canceled")
            return True
        return False

    # ---------------------------------------------------------------- 故障注入
    def _maybe_fault(self, stage: str) -> None:
        """只在 bench 里打开（FAULT_RATE>0），用来量"重试救回率"。"""
        if self.fault_rate <= 0:
            return
        import random
        if random.random() < self.fault_rate:
            raise IngestError(f"注入故障：{stage} 阶段随机失败")

