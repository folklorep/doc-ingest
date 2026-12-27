"""Unit and real SQLite race tests for the publication boundary."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier
import unittest

from fastapi import HTTPException
from db import Database
from parser import FileParser, pages_to_markdown
from publications import Publication, publish, current

TOPIC = "OPS-05.en"
QUOTE = "Open History and choose Export receipt."


class Publications(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name)/"cases.db"
        self.db = Database(self.path)
        self.addCleanup(self.db.close)
        self.db.create_document("first", "example.pdf", "0"*64, 2048)
        self.db.add_chunks("first", [{"page": 2, "text": QUOTE}])
        self.db.update_document("first", status="ready")
        self.item = Publication(doc_id="first", chunk_index=0, quote=QUOTE, expected_revision=0)

    def test_short_pdf_pages_are_not_merged(self):
        pages = [(1, "Page one"), (3, QUOTE), (4, "Page four")]
        result = FileParser().chunk(pages_to_markdown(pages), "a.pdf")
        self.assertEqual([c["page"] for c in result], [1, 3, 4])
        self.assertNotIn(QUOTE, result[0]["text"])
        self.assertIn(QUOTE, result[1]["text"])

    def test_only_ready_unique_excerpt(self):
        self.db.update_document("first", status="chunking")
        with self.assertRaises(HTTPException) as exc:
            publish(self.db._conn(), TOPIC, self.item)
        self.assertEqual(exc.exception.status_code, 409)
        self.db.update_document("first", status="ready")
        for text in ("Wrong excerpt", QUOTE + QUOTE):
            self.db.add_chunks("first", [{"text": text}])
            with self.assertRaises(HTTPException) as exc:
                publish(self.db._conn(), TOPIC, self.item)
            self.assertEqual(exc.exception.status_code, 422)

    def test_index_changed(self):
        publish(self.db._conn(), TOPIC, self.item)
        self.db.add_chunks("first", [{"text": QUOTE, "page": 8}])
        with self.assertRaises(HTTPException) as exc:
            current(self.db._conn(), TOPIC)
        self.assertEqual(exc.exception.detail, "index_changed")

    def test_reload_and_retire(self):
        original = publish(self.db._conn(), TOPIC, self.item)
        self.db.close()
        self.assertEqual(current(self.db._conn(), TOPIC), original)
        self.db.soft_delete_document("first")
        with self.assertRaises(HTTPException) as exc:
            current(self.db._conn(), TOPIC)
        self.assertEqual(exc.exception.status_code, 410)

    def test_12_publishers_one_revision(self):
        ready = Barrier(12, timeout=15)

        def contend(_):
            try:
                conn = self.db._conn()
                ready.wait()
                publish(conn, TOPIC, self.item)
                return 201
            except HTTPException as exc:
                return exc.status_code
            finally:
                self.db.close()

        with ThreadPoolExecutor(12) as pool:
            codes = list(pool.map(contend, range(12)))
        self.assertEqual(codes.count(201), 1)
        self.assertEqual(codes.count(409), 11)
        self.assertEqual(current(self.db._conn(), TOPIC)["revision"], 1)

    def test_wrong_language_does_not_fall_back(self):
        publish(self.db._conn(), TOPIC, self.item)
        with self.assertRaises(HTTPException) as exc:
            current(self.db._conn(), "OPS-05.zh")
        self.assertEqual(exc.exception.status_code, 404)


METRIC = "MET-05.en"
ROW = "MET-05.en | 2026-11 | p95_latency | 125 ms"


class MetricPublication(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.db = Database(Path(tmp.name) / "report.db")
        self.addCleanup(self.db.close)
        self.conn = self.db._conn()
        self.db.create_document("report", "monthly.pdf", "1"*64, 2048)
        self.db.update_document("report", status="ready")
        self.item = Publication(doc_id="report", chunk_index=0, quote=ROW, expected_revision=0)

    def seed(self, *lines):
        self.db.clear_chunks("report")
        self.db.add_chunks("report", [{"page": n+2, "text": text} for n, text in enumerate(lines)])

    def blocked(self, reason, **changes):
        with self.assertRaises(HTTPException) as exc:
            publish(self.conn, METRIC, self.item.model_copy(update=changes))
        self.assertEqual((exc.exception.status_code, exc.exception.detail), (422, reason))
        self.assertFalse(self.conn.in_transaction)

    def test_conflict_outside_quote(self):
        self.seed(ROW, "other page", ROW.replace("125", "210"))
        self.blocked("ambiguous_metric")
        self.assertEqual(self.conn.execute("SELECT COUNT(*) FROM publications").fetchone()[0], 0)

    def test_duplicate_with_different_spacing_or_unit(self):
        for line in [ROW, ROW.replace(" | ", "|"), ROW.replace("125 ms", "0.125 s")]:
            with self.subTest(line=line):
                self.seed(ROW, line)
                self.blocked("ambiguous_metric")

    def test_only_complete_records(self):
        for line in [ROW + "/day", "not " + ROW, ROW + " (estimate)", ROW + "; " + METRIC + " | bad"]:
            self.seed(line)
            self.blocked("invalid_metric_source")
        for line in [ROW.replace("125", "-1"), ROW.replace("11", "13"), ROW.replace("ms", "count"),
                     ROW.replace(".en", ".zh"), ROW.replace("125", "1e3")]:
            self.seed(line)
            self.blocked("invalid_metric_source", quote=line)

    def test_scan_requires_the_selected_key(self):
        from publications import validate_metrics
        self.seed(ROW.replace("11", "12"))
        with self.assertRaises(HTTPException) as exc:
            validate_metrics(self.conn, METRIC, self.item, ROW, 0)
        self.assertEqual(exc.exception.detail, "invalid_metric_source")

    def test_cross_line_claim_is_not_a_complete_row(self):
        wrapped = ROW.replace("125 ms", "125\nms")
        self.seed(wrapped)
        self.blocked("invalid_metric_source", quote=wrapped)

    def test_multiple_selected_keys_and_unrelated_identifiers(self):
        dec = ROW.replace("11", "12")
        both = ROW + "; " + dec
        self.seed("【page】\n" + both, ROW.replace("p95_latency | 125 ms", "requests | 125 count"),
                  ROW.replace(".en", ".zh"), ROW.replace("05", "01"))
        self.assertEqual(publish(self.conn, METRIC, self.item.model_copy(update={"quote": both}))["quote"], both)
        self.db.add_chunks("report", [{"index": 4, "text": dec.replace("125", "0")}])
        self.blocked("ambiguous_metric", quote=both, expected_revision=1)
        self.assertEqual(publish(self.conn, METRIC, self.item.model_copy(update={"expected_revision": 1}))["revision"], 2)

    def test_unselected_page_edits_invalidate_and_require_republication(self):
        for statement in ["UPDATE chunks SET text='new' WHERE idx=1",
                          "DELETE FROM chunks WHERE idx=1",
                          "INSERT INTO chunks(doc_id,idx,text) VALUES('report',2,'more')",
                          "INSERT OR REPLACE INTO chunks(doc_id,idx,text) VALUES('report',1,'other')"]:
            with self.subTest(statement=statement):
                self.seed(ROW, "other")
                rev = self.conn.execute("SELECT COUNT(*) FROM publications").fetchone()[0]
                item = self.item.model_copy(update={"expected_revision": rev})
                publish(self.conn, METRIC, item)
                self.conn.execute(statement)
                with self.assertRaises(HTTPException) as exc:
                    current(self.conn, METRIC)
                self.assertEqual((exc.exception.status_code, exc.exception.detail), (409, "index_changed"))

    def test_rollback_and_other_document_do_not_invalidate(self):
        self.seed(ROW, "other")
        first = publish(self.conn, METRIC, self.item)
        self.conn.execute("BEGIN IMMEDIATE")
        self.conn.execute("UPDATE chunks SET text='changed' WHERE idx=1")
        self.conn.rollback()
        self.db.create_document("unrelated", "other.pdf", "2"*64, 2048)
        self.db.add_chunks("unrelated", [{"text": ROW}])
        self.db.close()
        self.assertEqual(current(self.db._conn(), METRIC), first)

    def test_two_wal_connections_observe_atomic_invalidation(self):
        zh = ROW.replace(".en", ".zh")
        self.seed(ROW, zh, "appendix")
        first = publish(self.conn, METRIC, self.item)
        other = publish(self.conn, "MET-05.zh", self.item.model_copy(update={"chunk_index": 1, "quote": zh}))
        reader = Database(self.db.path)
        self.addCleanup(reader.close)
        self.conn.execute("BEGIN IMMEDIATE")
        self.conn.execute("UPDATE chunks SET text=? WHERE idx=2", (ROW.replace("125", "210"),))
        # A separate connection sees only the committed state, never a partial update.
        for source in (first, other):
            self.assertEqual(current(reader._conn(), source["topic"]), source)
        self.conn.commit()
        for source in (first, other):
            with self.assertRaises(HTTPException) as exc:
                current(reader._conn(), source["topic"])
            self.assertEqual(exc.exception.detail, "index_changed")
        self.blocked("ambiguous_metric", expected_revision=1)

    def test_legacy_publication_is_not_grandfathered(self):
        self.seed(ROW)
        publish(self.conn, METRIC, self.item)
        self.conn.execute("DELETE FROM metric_checks")
        with self.assertRaises(HTTPException) as exc:
            current(self.conn, METRIC)
        self.assertEqual(exc.exception.status_code, 409)


class ReadExperiment(unittest.TestCase):
    def test_experiment_checks_matching_outputs_and_invalidation(self):
        import io
        import json
        import runpy
        from contextlib import redirect_stdout
        from metric_bench import summary
        self.assertEqual(summary(list(range(1, 21))), {"median_ms": 10.5, "p95_ms": 19})
        output = io.StringIO()
        with redirect_stdout(output):
            runpy.run_module("metric_bench", run_name="__main__")
        result = json.loads(output.getvalue())
        self.assertEqual(result["samples"], 31)
        self.assertEqual([r["chunks"] for r in result["results"]], [10, 500, 5000])
        for row in result["results"]:
            for kind in ("publish", "read", "rescan_and_read"):
                self.assertGreaterEqual(row[kind]["p95_ms"], row[kind]["median_ms"])

    def test_benchmark_refuses_inconsistent_answers(self):
        from unittest.mock import patch
        import metric_bench

        with TemporaryDirectory() as tmp, patch.object(metric_bench, "current", return_value={}):
            with self.assertRaisesRegex(AssertionError, "publication changed"):
                metric_bench.run(tmp, 10)

    def test_benchmark_detects_missing_invalidation_or_wrong_error(self):
        from unittest.mock import patch
        import metric_bench

        def simulate_read(conn, topic):
            try:
                return current(conn, topic)
            except HTTPException:
                if wrong_error:
                    raise HTTPException(410, "withdrawn") from None
                return {}

        for wrong_error in (True, False):
            with TemporaryDirectory() as tmp, patch.object(metric_bench, "current", simulate_read):
                if wrong_error:
                    with self.assertRaises(HTTPException) as exc:
                        metric_bench.run(tmp, 10)
                    self.assertEqual(exc.exception.status_code, 410)
                else:
                    with self.assertRaisesRegex(AssertionError, "stale check survived"):
                        metric_bench.run(tmp, 10)
