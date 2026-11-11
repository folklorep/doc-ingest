# -*- coding: utf-8 -*-
"""测试：不碰网络、不用真 PDF，用假解析器把状态机的每条边界都压一遍。

为什么不用 pytest？
    和项目一保持一致：一个脚本跑完，全部断言，退出码说话。
    好处是 `python tests.py` 在任何装了依赖的机器上都能跑，不需要额外框架。

测试替身（stub）是这个文件的关键：
    StubParser 可以被要求"前 N 次必然失败"，于是"重试三次后成功"
    "重试三次后失败""不可重试错误只尝试一次"都能在毫秒级验证，
    不用真的去造一个坏文件。
"""
import hashlib
import shutil
import tempfile
import uuid
import time
import traceback
from pathlib import Path

from db import Database
from index import IndexManager
from parser import FileParser, IngestError, NoTextLayer, ParsedDoc
from worker import IngestWorker

_checks = 0
_failed = 0

BASE = Path(__file__).resolve().parent
TMP_ROOT = BASE / ".tmp"
TMP_ROOT.mkdir(exist_ok=True)


def mkdtemp(prefix: str) -> str:
    """在工程目录下开临时目录。

    不用 tempfile.mkdtemp / gettempdir：
      - 很多受限环境（容器/沙箱/CI）对系统 temp 没有写权限
      - 本项目实测：mkdtemp 建出来的目录在部分沙箱里不可写，而 os.mkdir 可以
    所以自己拼名字 + os.mkdir，行为和可移植性都更可控。
    """
    d = TMP_ROOT / f"{prefix}{uuid.uuid4().hex[:10]}"
    d.mkdir(parents=True, exist_ok=False)
    return str(d)


def ok(cond, msg="断言失败"):
    global _checks, _failed
    _checks += 1
    if not cond:
        _failed += 1
        raise AssertionError(msg)


def eq(a, b, msg=""):
    ok(a == b, f"{msg} 期望 {b!r}，实际 {a!r}")


# ============================================================ 测试替身
class StubParser:
    """假解析器：可以指定"前 N 次解析失败"，用来验证重试与退避。"""

    def __init__(self, fail_times: int = 0, err: Exception | None = None, n_chunks: int = 6):
        self.fail_times = fail_times
        self.err = err or IngestError("模拟解析失败")
        self.n_chunks = n_chunks
        self.parse_calls = 0

    def parse(self, path):
        self.parse_calls += 1
        if self.fail_times > 0:
            self.fail_times -= 1
            raise self.err
        return ParsedDoc(pages=[(1, "第一页正文" * 20)],
                         markdown="## 第 1 页 · 1\n" + "正文内容" * 200)

    def chunk(self, markdown, source):
        return [
            {"text": f"第{i}块 " + "内容" * 40, "heading": "第 1 页 · 1", "page": 1,
             "index": i, "chars": 80, "body": "x", "source": source, "path": []}
            for i in range(self.n_chunks)
        ]


class Env:
    """一个隔离的测试环境：临时目录 + 独立 SQLite + 自己的索引和 worker。"""

    def __init__(self, parser=None, **kw):
        self.dir = Path(mkdtemp("ingest-test-"))
        self.db = Database(self.dir / "test.db")
        self.index = IndexManager(self.db)
        self.index.rebuild()
        self.uploads = self.dir / "uploads"
        self.work = self.dir / "work"
        self.uploads.mkdir()
        self.work.mkdir()
        kw.setdefault("threads", 1)
        kw.setdefault("poll_s", 0.01)
        kw.setdefault("retry_base_s", 0.01)      # 测试里把退避压到毫秒
        self.worker = IngestWorker(self.db, self.index, self.uploads, self.work,
                                   parser=parser or StubParser(), **kw)

    def add_doc(self, name="测试.pdf", content=b"hello world", doc_id="d1", job_id="j1"):
        sha = hashlib.sha256(content).hexdigest()
        (self.uploads / (sha + Path(name).suffix)).write_bytes(content)
        doc = self.db.create_document(doc_id, name, sha, len(content))
        job = self.db.create_job(job_id, doc["id"])
        return doc, job

    def run_until_done(self, job_id="j1", timeout=5.0):
        deadline = time.time() + timeout
        while time.time() < deadline:
            self.worker.run_until_idle()
            job = self.db.get_job(job_id)
            if job["stage"] in ("ready", "failed", "canceled"):
                return job
            time.sleep(0.02)
        return self.db.get_job(job_id)

    def close(self):
        self.db.close()
        shutil.rmtree(self.dir, ignore_errors=True)


# ============================================================ 用例
def test_happy_path():
    """正常链路：四个阶段走完，计时齐全，块和页码都落库。"""
    env = Env()
    try:
        env.add_doc()
        job = env.db.claim_next_job()
        eq(job["stage"], "parsing", "认领后应进入 parsing")
        env.worker.process_one(job)

        j = env.db.get_job("j1")
        eq(j["stage"], "ready", "最终状态")
        eq(j["progress"], 1.0, "进度")
        ok(j["parse_ms"] is not None, "parse_ms 应该被记录")
        ok(j["chunk_ms"] is not None, "chunk_ms 应该被记录")
        ok(j["index_ms"] is not None, "index_ms 应该被记录")
        ok(j["t_finished"], "完成时间应写入")

        doc = env.db.get_document("d1")
        eq(doc["chunk_count"], 6, "块数")
        eq(doc["status"], "ready", "文档状态")
        eq(env.db.count_chunks(), 6, "库里块总数")

        hits = env.index.search("内容", 3)
        ok(len(hits) > 0, "索引应能检索到")
        eq(hits[0]["page"], 1, "命中结果要带页码")
        ok(hits[0]["score"] > 0, "分数应大于 0")
    finally:
        env.close()


def test_sha256_idempotency():
    """幂等键：同一份内容只能有一条 documents 记录（DB 唯一约束兜底）。"""
    env = Env()
    try:
        doc, _ = env.add_doc()
        found = env.db.find_document_by_hash(doc["sha256"])
        ok(found is not None, "应能按哈希查到")
        eq(found["id"], doc["id"], "查到的应是同一份")

        import sqlite3
        raised = False
        try:
            env.db.create_document("d2", "另一个名字.pdf", doc["sha256"], 123)
        except sqlite3.IntegrityError:
            raised = True
        ok(raised, "相同 sha256 必须被唯一约束挡住")
        eq(len(env.db.list_documents()), 1, "文档数不应变成 2")
    finally:
        env.close()


def test_retry_then_success():
    """失败两次、第三次成功：attempts 应为 3，最终 ready。"""
    env = Env(parser=StubParser(fail_times=2))
    try:
        env.add_doc()
        job = env.run_until_done()

        eq(job["stage"], "ready", "重试后应成功")
        eq(job["attempts"], 3, "应正好尝试 3 次")
        eq(job["error_code"], None, "成功后错误码应被清掉")
        eq(env.db.count_chunks(), 6, "最终仍只有一份块（重跑没有翻倍）")
    finally:
        env.close()


def test_non_retryable_short_circuit():
    """不可重试错误（扫描件）：只尝试一次就判失败，不浪费重试。"""
    env = Env(parser=StubParser(fail_times=99, err=NoTextLayer("没有文本层")))
    try:
        env.add_doc()
        job = env.run_until_done()

        eq(job["stage"], "failed", "应直接失败")
        eq(job["attempts"], 1, "不可重试错误只该尝试 1 次")
        eq(job["error_code"], "NO_TEXT_LAYER", "错误码")
        eq(env.db.get_document("d1")["status"], "failed", "文档状态同步为 failed")
    finally:
        env.close()


def test_exhausted_retries():
    """可重试错误耗尽次数：尝试 max_attempts 次后判失败。"""
    env = Env(parser=StubParser(fail_times=99))
    try:
        env.add_doc()
        job = env.run_until_done()
        eq(job["stage"], "failed", "应最终失败")
        eq(job["attempts"], 3, "应正好用满 3 次")
        eq(job["error_code"], "INGEST_ERROR", "错误码")
        eq(env.db.count_chunks(), 0, "失败不应留下半份索引")
    finally:
        env.close()


def test_resume_from_stage():
    """崩溃续跑：从 chunking 阶段接着做，不重新解析、不消耗 attempts。"""
    env = Env()
    try:
        doc, _ = env.add_doc()
        (env.work / f"{doc['id']}.md").write_text(
            "## 第 1 页 · 1\n" + "正文内容" * 200, encoding="utf-8")

        # 模拟真实时序：任务被认领过一次（attempts=1）→ 解析完 → 卡在 chunking
        env.db.claim_next_job()
        env.db.set_stage("j1", "chunking", 0.4)
        env.db.update_document(doc["id"], pages=1, status="chunking")

        n = env.db.resume_interrupted()
        eq(n, 1, "应识别出 1 个中断任务")
        j = env.db.get_job("j1")
        eq(j["stage"], "pending", "中断任务应回到 pending")
        eq(j["restart_stage"], "chunking", "应记住从哪一步续")
        eq(j["attempts"], 1, "崩溃不应额外消耗 attempts")

        job = env.run_until_done()
        eq(job["stage"], "ready", "续跑应完成")
        eq(job["parse_ms"], None, "续跑不应重新解析（parse_ms 为空）")
        ok(job["chunk_ms"] is not None, "应从 chunking 继续，chunk_ms 有值")
        eq(env.db.count_chunks(), 6, "块数")
    finally:
        env.close()


def test_cancel():
    """取消：在阶段边界生效，任务进入 canceled，不算失败。"""
    env = Env()
    try:
        env.add_doc()
        ok(env.db.request_cancel("j1"), "pending 任务应可请求取消")
        job = env.db.claim_next_job()
        env.worker.process_one(job)

        j = env.db.get_job("j1")
        eq(j["stage"], "canceled", "应被取消")
        eq(env.db.get_document("d1")["status"], "canceled", "文档状态")
        eq(env.db.count_chunks(), 0, "取消后不应留下块")
        ok(not env.db.request_cancel("j1"), "已结束的任务不能再取消")
    finally:
        env.close()


def test_delete_removes_index():
    """删除：软删记录 + 硬删块 + 重建索引后检索不到。"""
    env = Env()
    try:
        env.add_doc()
        env.run_until_done()
        ok(len(env.index.search("内容", 3)) > 0, "删除前应能检索到")

        ok(env.db.soft_delete_document("d1"), "软删应成功")
        env.index.rebuild()
        eq(len(env.index.search("内容", 3)), 0, "删除后不应再检索到")
        eq(env.db.count_chunks(), 0, "块应被清掉")
        eq(len(env.db.list_documents()), 0, "列表里不应再有")
    finally:
        env.close()


def test_event_bus_pushes_every_stage():
    """事件总线：worker 每推进一个阶段就广播，订阅者一条都不能漏。

    这是"SSE 不靠轮询"的底气所在 —— 切分只要 10ms，轮询必然漏，推送不会。
    """
    from events import EventBus

    bus = EventBus()
    env = Env(bus=bus)
    try:
        env.add_doc()
        q = bus.subscribe("j1")
        env.run_until_done()

        stages, last_seq = [], 0
        while not q.empty():
            job = q.get_nowait()
            ok(job["seq"] > last_seq, "seq 必须单调递增")
            last_seq = job["seq"]
            stages.append(job["stage"])

        eq(stages, ["parsing", "chunking", "indexing", "ready"], "四个阶段都要推")
        eq(bus.subscriber_count("j1"), 1, "订阅计数")
        bus.unsubscribe("j1", q)
        eq(bus.subscriber_count("j1"), 0, "退订后应为 0")
    finally:
        env.close()


def test_seq_monotonic():
    """SSE 依赖 seq：每次状态变化都必须递增，否则前端会漏事件。"""
    env = Env()
    try:
        env.add_doc()
        s0 = env.db.get_job("j1")["seq"]
        env.db.set_stage("j1", "chunking", 0.4)
        s1 = env.db.get_job("j1")["seq"]
        ok(s1 > s0, f"seq 应递增 {s0} -> {s1}")
        env.db.finish_job("j1")
        s2 = env.db.get_job("j1")["seq"]
        ok(s2 > s1, "完成也应产生一次事件")
    finally:
        env.close()


def test_page_metadata_with_real_parser():
    """真解析器 + 真切分器：页码必须进到每个块里（这是"可追溯"的地基）。"""
    from bench import make_pdf

    tmp = Path(mkdtemp("ingest-pdf-"))
    try:
        pdf = make_pdf(tmp / "sample.pdf", pages=3, marker="页码测试")
        parser = FileParser()
        parsed = parser.parse(pdf)

        eq(parsed.page_count, 3, "页数")
        ok(parsed.text_chars > 200, "应抽出足够的文本")
        chunks = parser.chunk(parsed.markdown, "sample.pdf")
        ok(len(chunks) > 0, "应切出块")
        ok(all(isinstance(c["page"], int) for c in chunks), "每块都要有整数页码")
        ok(all(1 <= c["page"] <= 3 for c in chunks), "页码应在 1..3 之间")
        ok(any("第 3 页" in (c["heading"] or "") for c in chunks), "应覆盖到第 3 页")
        ok(max(c["chars"] for c in chunks) <= 1500, "入库侧应把超大块切掉")
        ok(len({c["page"] for c in chunks}) == 3, "三页都要有块")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def test_scanned_pdf_is_not_retryable():
    """没有文字层的 PDF 必须是 NO_TEXT_LAYER 且不可重试。"""
    from reportlab.pdfgen import canvas

    tmp = Path(mkdtemp("ingest-scan-"))
    try:
        blank = tmp / "blank.pdf"
        c = canvas.Canvas(str(blank))
        c.showPage()                              # 一页白纸，没有任何文字
        c.save()

        try:
            FileParser().parse(blank)
        except NoTextLayer as e:
            ok(not e.retryable, "NO_TEXT_LAYER 必须不可重试")
            eq(e.code, "NO_TEXT_LAYER", "错误码")
            return
        raise AssertionError("空 PDF 应该抛 NoTextLayer")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


TESTS = [
    test_happy_path,
    test_sha256_idempotency,
    test_retry_then_success,
    test_non_retryable_short_circuit,
    test_exhausted_retries,
    test_resume_from_stage,
    test_cancel,
    test_delete_removes_index,
    test_event_bus_pushes_every_stage,
    test_seq_monotonic,
    test_page_metadata_with_real_parser,
    test_scanned_pdf_is_not_retryable,
]


def main() -> int:
    print(f"运行 {len(TESTS)} 个用例…\n")
    for t in TESTS:
        try:
            t()
            print(f"  PASS  {t.__name__}")
        except Exception as e:
            print(f"  FAIL  {t.__name__}: {e}")
            traceback.print_exc()
    print(f"\n共 {_checks} 个断言，失败 {_failed} 个")
    return 1 if _failed else 0


if __name__ == "__main__":
    raise SystemExit(main())



