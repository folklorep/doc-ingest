# -*- coding: utf-8 -*-
"""基准测试：所有写进简历的数字都必须能从这里重跑出来。

用法：
    python bench.py make-pdf            # 生成 200 页样本 PDF（assets/200pages.pdf）
    python bench.py baseline            # 单文件全链路耗时分解
    python bench.py idempotency         # 同内容重复上传
    python bench.py faults --rate 0.2   # 故障注入下的成功率
    python bench.py concurrency --threads 1
    python bench.py concurrency --threads 4
    python bench.py rebuild             # 冷启动全量重建索引
    python bench.py all                 # 全跑，输出一张总表 + bench_results.json

设计原则：
    ① 走真 HTTP（requests → uvicorn），不直接调函数 —— 否则测的不是用户路径
    ② 每个场景用独立的 data 目录和端口 —— 互不污染
    ③ 结果落盘成 JSON —— README 和简历里的数字必须能一键复现
"""
import argparse
import json
import os
import shutil
import socket
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import requests

BASE = Path(__file__).resolve().parent
ASSETS = BASE / "assets"
BENCH_DIR = BASE / "data" / "bench"
FONT = BASE.parent / "msyh-regular.ttf"       # 复用工作区里的中文字体
SAMPLE_SRC = BASE.parent / "llm-agent-lite" / "data" / "docs" / "学习笔记.md"
RESULT_FILE = BASE / "bench_results.json"

A4_W, A4_H = 595, 842


# ============================================================ 造数据
def _paragraphs() -> list:
    """从项目一的笔记里取真实中文段落，保证检索能命中。"""
    text = SAMPLE_SRC.read_text(encoding="utf-8-sig") if SAMPLE_SRC.exists() else ""
    paras = [p.strip() for p in text.split("\n\n") if len(p.strip()) > 40]
    if not paras:
        paras = [
            "检索系统的瓶颈往往不在排序算法，而在召回深度与字面匹配的范式。",
            "工具调用失败时，把异常原文回传给模型，比自己做错误映射更可靠。",
            "把状态落进数据库，进程重启后才能从断点继续。",
        ]
    return paras


def make_pdf(path: Path, pages: int = 200, marker: str = "") -> Path:
    """生成一份可重复的中文 PDF：正文取真实段落，页码与标记用于区分不同文件。"""
    from reportlab.lib.pagesizes import A4
    from reportlab.pdfbase import pdfmetrics
    from reportlab.pdfbase.ttfonts import TTFont
    from reportlab.pdfgen import canvas

    path.parent.mkdir(parents=True, exist_ok=True)
    if FONT.exists():
        pdfmetrics.registerFont(TTFont("MSYH", str(FONT)))
        font = "MSYH"
    else:                                        # 没字体就退回内置（中文会缺字，但能跑）
        font = "Helvetica"

    paras = _paragraphs()
    c = canvas.Canvas(str(path), pagesize=A4)
    c.setTitle(path.name)
    per_line = 44                                # 一行约 44 个汉字
    line_h = 18

    for p in range(1, pages + 1):
        c.setFont(font, 15)
        c.drawString(56, A4_H - 56, f"第 {p} 页 · {marker or path.stem}")
        c.setFont(font, 9.5)
        y, used = A4_H - 92, 0
        while y > 60 and used < 40:              # 每页约 40 行
            para = paras[(p * 7 + used) % len(paras)]
            for i in range(0, len(para), per_line):
                seg = para[i:i + per_line]
                c.drawString(56, y, seg)
                y -= line_h
                used += 1
                if used >= 40 or y <= 60:
                    break
        c.showPage()
    c.save()
    return path


# ============================================================ 起服务
def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Server:
    """一台用完即弃的服务：独立数据目录 + 独立端口 + 独立日志。"""

    def __init__(self, name: str, threads: int = 2, fault: float = 0.0,
                 attempts: int = 3):
        self.dir = BENCH_DIR / name
        self.port = free_port()
        self.fault = fault
        self.threads = threads
        self.attempts = attempts
        self.proc = None
        self.log_path = self.dir / "server.log"

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    def __enter__(self):
        if self.dir.exists():
            shutil.rmtree(self.dir)
        self.dir.mkdir(parents=True, exist_ok=True)
        env = dict(os.environ)
        env.update({
            "INGEST_DATA": str(self.dir / "data"),
            "INGEST_THREADS": str(self.threads),
            "INGEST_FAULT_RATE": str(self.fault),
            "INGEST_MAX_ATTEMPTS": str(self.attempts),
            "PYTHONIOENCODING": "utf-8",
        })
        self._log = self.log_path.open("w", encoding="utf-8")
        self.proc = subprocess.Popen(
            [sys.executable, "-m", "uvicorn", "app:app",
             "--host", "127.0.0.1", "--port", str(self.port), "--log-level", "warning"],
            cwd=str(BASE), env=env, stdout=self._log, stderr=subprocess.STDOUT,
        )
        deadline = time.time() + 40
        while time.time() < deadline:
            try:
                if requests.get(self.url + "/health", timeout=1).ok:
                    return self
            except requests.RequestException:
                pass
            if self.proc.poll() is not None:
                self._log.flush()
                raise RuntimeError(f"服务启动失败，日志：{self.log_path}\n"
                                   + self.log_path.read_text(encoding='utf-8')[-2000:])
            time.sleep(0.15)
        raise RuntimeError("服务启动超时")

    def __exit__(self, *exc):
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.proc.kill()
        self._log.close()

    # ------------------------------------------------------------ 客户端
    def upload(self, path: Path, name: str | None = None):
        with path.open("rb") as f:
            r = requests.post(self.url + "/documents",
                              files={"file": (name or path.name, f)}, timeout=120)
        r.raise_for_status()
        return r.json()

    def job(self, job_id: str):
        return requests.get(f"{self.url}/jobs/{job_id}", timeout=30).json()

    def wait(self, job_id: str, timeout: float = 300) -> dict:
        t0 = time.perf_counter()
        deadline = t0 + timeout
        while time.perf_counter() < deadline:
            j = self.job(job_id)
            if j["stage"] in ("ready", "failed", "canceled"):
                j["wall_s"] = round(time.perf_counter() - t0, 3)
                return j
            time.sleep(0.05)
        raise TimeoutError(f"任务 {job_id} 超时")


# ============================================================ 场景
def scenario_baseline(pdf: Path) -> dict:
    with Server("baseline") as s:
        t0 = time.perf_counter()
        up = s.upload(pdf)
        job = s.wait(up["job_id"])
        wall = round(time.perf_counter() - t0, 3)

        queries = ["梯度下降的学习率", "工具调用失败怎么办", "二义性与上下文"]
        lat = []
        for q in queries:
            t = time.perf_counter()
            hits = requests.get(f"{s.url}/search", params={"q": q, "top_k": 3}, timeout=30).json()
            lat.append((time.perf_counter() - t) * 1000)
        first = requests.get(f"{s.url}/search", params={"q": queries[0], "top_k": 1},
                             timeout=30).json()["hits"]
        rb = requests.post(s.url + "/index/rebuild", timeout=120).json()

        return {
            "file": pdf.name,
            "size_mb": round(pdf.stat().st_size / 1024 / 1024, 2),
            "pages": job["document"]["pages"],
            "chunks": job["document"]["chunk_count"],
            "wall_s": wall,
            "parse_ms": job["parse_ms"],
            "chunk_ms": job["chunk_ms"],
            "index_ms": job["index_ms"],
            "search_avg_ms": round(sum(lat) / len(lat), 1),
            "top_hit_page": first[0]["page"] if first else None,
            "top_hit_score": first[0]["score"] if first else None,
            "rebuild_ms": rb["rebuild_ms"],
        }


def scenario_idempotency(pdf: Path) -> dict:
    with Server("idempotency") as s:
        first = s.upload(pdf)
        s.wait(first["job_id"])
        doc_id = first["doc_id"]

        dup = 0
        for _ in range(4):
            r = s.upload(pdf)
            if r.get("duplicate"):
                dup += 1
        # 同内容不同文件名，也必须命中幂等（幂等键是内容，不是文件名）
        same = s.upload(pdf, name="改了个名字但内容一样.pdf")
        docs = requests.get(s.url + "/documents", timeout=30).json()
        chunks = requests.get(s.url + "/health", timeout=30).json()["chunks"]
        return {
            "uploads": 6,
            "duplicate_hits": dup + (1 if same.get("duplicate") else 0),
            "documents": docs["count"],
            "chunks_total": chunks,
            "same_doc_id": doc_id == same.get("doc_id"),
            "duplicate_by_renamed_file": bool(same.get("duplicate")),
        }


def scenario_faults(rate: float, n: int) -> dict:
    pdfs = []
    for i in range(n):
        p = ASSETS / f"fault_{i}.pdf"
        if not p.exists():
            make_pdf(p, pages=6, marker=f"故障样本 {i}")
        pdfs.append(p)

    with Server("faults", fault=rate, attempts=3) as s:
        job_ids, t0 = [], time.perf_counter()
        for p in pdfs:
            job_ids.append(s.upload(p)["job_id"])
        jobs = [s.wait(j) for j in job_ids]
        total_s = round(time.perf_counter() - t0, 2)

        ready = [j for j in jobs if j["stage"] == "ready"]
        retried = [j for j in jobs if (j["attempts"] or 0) > 1]
        # 关键：故障是"每个阶段"注入的（3 个阶段），所以单次尝试的失败率不是 rate，
        # 而是 1-(1-rate)^3。不把这一步说清楚，"20% 注入怎么只成功 85%"就答不上来。
        attempt_fail = 1 - (1 - rate) ** 3
        return {
            "fault_rate_per_stage": rate,
            "attempt_fail_prob": round(attempt_fail * 100, 1),
            "docs": n,
            "total_s": total_s,
            "succeeded": len(ready),
            "failed": sum(1 for j in jobs if j["stage"] == "failed"),
            "success_rate": round(len(ready) / n * 100, 1),
            "success_if_no_retry": round((1 - attempt_fail) * 100, 1),
            "retried_jobs": len(retried),
            "retry_saved": round(len(retried) / n * 100, 1),
            "avg_attempts": round(sum(j["attempts"] for j in jobs) / n, 2),
        }


def scenario_concurrency(n: int, threads: int) -> dict:
    pdfs = []
    for i in range(n):
        p = ASSETS / f"conc_{i}.pdf"
        if not p.exists():
            make_pdf(p, pages=8, marker=f"并发样本 {i}")
        pdfs.append(p)

    with Server("conc", threads=threads) as s:
        t0 = time.perf_counter()

        def one(p):
            t = time.perf_counter()
            j = s.upload(p)
            done = s.wait(j["job_id"])
            return time.perf_counter() - t, done["stage"]

        with ThreadPoolExecutor(max_workers=n) as ex:
            results = list(ex.map(one, pdfs))
        total = round(time.perf_counter() - t0, 2)

    times = sorted(r[0] for r in results)
    p95 = times[max(0, int(len(times) * 0.95) - 1)]
    return {
        "threads": threads,
        "docs": n,
        "total_s": total,
        "avg_s": round(sum(times) / len(times), 2),
        "p95_s": round(p95, 2),
        "ok": sum(1 for r in results if r[1] == "ready"),
        "throughput_docs_per_min": round(n / total * 60, 1),
    }


def scenario_rebuild(pdf: Path) -> dict:
    with Server("rebuild") as s:
        up = s.upload(pdf)
        s.wait(up["job_id"])
        runs = []
        for _ in range(3):
            r = requests.post(s.url + "/index/rebuild", timeout=120).json()
            runs.append(r["rebuild_ms"])
        h = requests.get(s.url + "/health", timeout=30).json()
        return {"chunks": h["chunks"], "rebuild_ms_runs": runs,
                "rebuild_ms_avg": round(sum(runs) / len(runs), 1)}


# ============================================================ 输出
def show(title: str, data: dict) -> None:
    print(f"\n=== {title} ===")
    for k, v in data.items():
        if isinstance(v, list):
            v = ", ".join(str(x) for x in v)
        print(f"  {k:<28} {v}")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("scenario", choices=[
        "make-pdf", "baseline", "idempotency", "faults", "concurrency", "rebuild", "all"])
    ap.add_argument("--pages", type=int, default=200)
    ap.add_argument("--rate", type=float, default=0.2)
    ap.add_argument("--n", type=int, default=20)
    ap.add_argument("--threads", type=int, default=1)
    args = ap.parse_args()

    ASSETS.mkdir(parents=True, exist_ok=True)
    pdf = ASSETS / "200pages.pdf"

    if args.scenario == "make-pdf" or not pdf.exists():
        if args.scenario != "make-pdf" and not pdf.exists():
            make_pdf(pdf, args.pages)
        else:
            make_pdf(pdf, args.pages)
            print(f"生成 {pdf} ({pdf.stat().st_size/1024/1024:.2f} MB, {args.pages} 页)")
            if args.scenario == "make-pdf":
                return

    results = {}
    if args.scenario in ("baseline", "all"):
        results["baseline"] = scenario_baseline(pdf)
        show("baseline 单文件全链路", results["baseline"])
    if args.scenario in ("idempotency", "all"):
        results["idempotency"] = scenario_idempotency(pdf)
        show("idempotency 重复上传", results["idempotency"])
    if args.scenario in ("faults", "all"):
        results["faults"] = scenario_faults(args.rate, args.n)
        show("faults 故障注入", results["faults"])
    if args.scenario == "concurrency":
        results["concurrency"] = scenario_concurrency(args.n, args.threads)
        show(f"concurrency {args.threads} 线程", results["concurrency"])
    if args.scenario == "all":
        results["concurrency_1"] = scenario_concurrency(10, 1)
        show("concurrency 1 线程", results["concurrency_1"])
        results["concurrency_4"] = scenario_concurrency(10, 4)
        show("concurrency 4 线程", results["concurrency_4"])
    if args.scenario in ("rebuild", "all"):
        results["rebuild"] = scenario_rebuild(pdf)
        show("rebuild 全量重建索引", results["rebuild"])

    if results:
        RESULT_FILE.write_text(json.dumps(results, ensure_ascii=False, indent=2),
                               encoding="utf-8")
        print(f"\n结果已写入 {RESULT_FILE}")


if __name__ == "__main__":
    main()
