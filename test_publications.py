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
