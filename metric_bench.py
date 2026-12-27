"""Standalone SQLite experiment on fictional indexed chunks. No HTTP or LLM."""
import json
from math import ceil
from pathlib import Path
import platform
import sqlite3
from statistics import median
from tempfile import TemporaryDirectory
from time import perf_counter_ns

from fastapi import HTTPException

from db import Database
from publications import Publication, current, publish, validate_metrics

TOPIC = "MET-05.en"
ROW = TOPIC + " | 2026-11 | p95_latency | 125 ms"
REPEATS = 31


def summary(values):
    return {"median_ms": round(median(values), 4),
            "p95_ms": round(sorted(values)[ceil(.95 * len(values)) - 1], 4)}


def run(directory, size):
    db = Database(Path(directory) / f"{size}.db")
    try:
        db.create_document("report", "demo.pdf", "a"*64, 4096)
        conn = db._conn()
        # A single matching record. The rest are independent non-metric paragraphs.
        chunks = [{"page": 1, "text": ROW}] + [
            {"page": i+1, "text": f"Section {i}. " + "Synthetic example. " * 25}
            for i in range(1, size)]
        with conn:
            conn.execute("BEGIN IMMEDIATE")
            db.add_chunks("report", chunks)
            db.update_document("report", status="ready", chunk_count=size)
        item = Publication(doc_id="report", chunk_index=0, quote=ROW, expected_revision=0)
        samples = {"publish": [], "read": [], "rescan_and_read": []}
        for i in range(REPEATS + 3):
            item.expected_revision = i
            start = perf_counter_ns()
            expected = publish(conn, TOPIC, item)
            elapsed = perf_counter_ns() - start
            if i >= 3:
                samples["publish"].append(elapsed / 1e6)
            # Alternate order to avoid always warming pages for the same method.
            for rescan in ([False, True] if i % 2 else [True, False]):
                start = perf_counter_ns()
                if rescan:
                    validate_metrics(conn, TOPIC, item, ROW, 0)
                result = current(conn, TOPIC)
                elapsed = perf_counter_ns() - start
                if result != expected:
                    raise AssertionError("publication changed")
                if i >= 3:
                    samples["rescan_and_read" if rescan else "read"].append(elapsed / 1e6)
        conn.execute("UPDATE chunks SET text=? WHERE idx=?", (ROW.replace("125", "210"), size-1))
        try:
            current(conn, TOPIC)
        except HTTPException as exc:
            if exc.status_code != 409 or exc.detail != "index_changed":
                raise
        else:
            raise AssertionError("stale check survived")
        return {"chunks": size, **{k: summary(v) for k, v in samples.items()}}
    finally:
        db.close()


def benchmark():
    with TemporaryDirectory() as tmp:
        return {"python": platform.python_version(), "sqlite": sqlite3.sqlite_version,
                "samples": REPEATS, "results": [run(tmp, n) for n in [10, 500, 5000]]}


if __name__ == "__main__":
    print(json.dumps(benchmark(), indent=2))
