"""Live localhost integration with fictional data and disposable tokens."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import sqlite3
from db import Database
import tempfile
import unittest

from spaces import gateway, generate
from replay import ingest, serve
import scoped

PATH = "/v1/policies/OPS-05.en"
QUESTION = {"question":"Export an electronic receipt"}
PREVIEW = "/v1/grounded/preview"


class Workspaces(unittest.TestCase):
    def test_drained_workers_release_handles(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = Database(tmp+"/handles.db")
            with ThreadPoolExecutor(1) as pool:
                handle = pool.submit(db._conn).result()
            db.close_all()
            with self.assertRaises(sqlite3.ProgrammingError):
                handle.execute("SELECT 1")
            db.close_all()

    def test_config(self):
        _, digest = generate()
        member = dict(space="a", role="viewer", sha256=digest)
        for data in ([], [member, member], [dict(member,space="../")], [dict(member,role="all")]):
            with self.assertRaises(ValueError):
                gateway("unused",data)

    def test_replay(self):
        members, keys = [], {}
        for space in ("alpha", "beta"):
            for role in ("publisher", "analyst", "viewer"):
                token, digest = generate()
                members.append(dict(space=space, role=role, sha256=digest))
                keys[space, role] = {"Authorization":"Bearer "+token}

        a,b = [keys[s,"publisher"] for s in ("alpha","beta")]
        va,vb = [keys[s,"viewer"] for s in ("alpha","beta")]
        analyst = keys["alpha","analyst"]
        with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
            docs = stack.enter_context(serve(gateway(tmp, members)))
            def read(topic, auth):
                return docs.get("/v1/policies/"+topic, headers={"Authorization":auth})
            agent = stack.enter_context(serve(scoped.create_app(read)))
            self.assertEqual(docs.get("/documents").status_code,401)
            self.assertEqual(docs.get("/search?q=demo",headers=list(a.items())+list(b.items())).status_code,401)
            for headers, quote in [(a,"Export receipt using Alpha portal."),(b,"Export receipt using Beta portal.")]:
                docs.headers.update(headers)
                record = ingest(docs, 1, quote)
                del docs.headers["Authorization"]
                response = docs.post(PATH,headers=headers,json=dict(record,expected_revision=0))
                self.assertEqual(response.status_code,201)
            files = docs.get("/documents",headers=analyst).json()["documents"]
            self.assertEqual(len(files),1)
            doc = "/documents/"+files[0]["id"]
            job = "/jobs/"+files[0]["job"]["id"]
            for path in (doc,job,job+"/events"):
                self.assertEqual(docs.get(path,headers=b).status_code,404)
            self.assertEqual(docs.delete(doc,headers=b).status_code,404)
            self.assertEqual(docs.post(job+"/cancel",headers=b).status_code,404)
            self.assertEqual(docs.post("/documents",headers=analyst).status_code,403)
            self.assertEqual(docs.delete(doc,headers=analyst).status_code,403)
            for path in ("/documents",doc,job,job+"/events","/search?q=portal",PATH+"/history","/stats"):
                self.assertEqual(docs.get(path,headers=va).status_code,403)
            self.assertEqual(docs.post(PATH,headers=va).status_code,403)
            spoof = dict(analyst, **{"X-Workspace":"beta"})
            hits = docs.get("/search?q=portal&space=beta",headers=spoof).raise_for_status().json()["hits"]
            self.assertTrue(hits)
            self.assertTrue(all(h["doc_id"] == files[0]["id"] for h in hits))
            def preview(i):
                return agent.post(PREVIEW,headers=vb if i%2 else va,json=QUESTION).raise_for_status().json()
            with ThreadPoolExecutor(6) as pool:
                results = list(pool.map(preview, range(24)))
            for i, result in enumerate(results):
                self.assertEqual(result["draft"], "Export receipt using "+("Beta" if i%2 else "Alpha")+" portal.")
            prior = dict(QUESTION,source=results[0]["source"],draft=results[0]["draft"])
            for headers in (vb, {}, {"Authorization":"Bearer "+generate()[0]}):
                check = agent.post("/v1/grounded/check",headers=headers,json=prior).json()
                self.assertEqual(check["status"],"review")
                self.assertIsNone(check["draft"])
                self.assertIsNone(check["source"])
            self.assertEqual(docs.delete(doc,headers=a).status_code,200)
            self.assertIsNone(preview(0)["draft"])
            self.assertEqual(preview(1)["draft"],results[1]["draft"])


class AccessBoundaries(unittest.TestCase):
    def setUp(self):
        from fastapi.testclient import TestClient
        from pathlib import Path
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        members = []
        self.headers = {}
        for role in ["viewer", "analyst", "publisher"]:
            token, digest = generate()
            members.append(dict(space="qa", role=role, sha256=digest))
            self.headers[role] = {"Authorization": "Bearer "+token}
        self.client = self.enterContext(TestClient(gateway(self.root, members)))

    def test_denials_are_private(self):
        for auth in ({}, {"Authorization":"Basic sample"}, {"Authorization":"Bearer short"}):
            result = self.client.get(PATH, headers=auth)
            self.assertEqual(result.status_code, 401)
            self.assertEqual(result.headers["www-authenticate"], "Bearer")
            self.assertIn("no-store", result.headers["cache-control"])

    def test_read_access_does_not_grant_write_access(self):
        for role in ["viewer", "analyst"]:
            for path in (PATH, "/index/rebuild", "/jobs/j_000000000000/cancel"):
                with self.subTest(role=role, path=path):
                    result = self.client.post(path, headers=self.headers[role])
                    self.assertEqual(result.status_code, 403)
                    self.assertEqual(result.headers["x-content-scope"], "workspace")
                    self.assertIn("no-store", result.headers["cache-control"])

    def test_current_excerpt_does_not_grant_history(self):
        self.assertEqual(self.client.get(PATH, headers=self.headers["viewer"]).status_code, 404)
        for role in ("analyst", "viewer"):
            self.assertEqual(self.client.get(PATH+"/history", headers=self.headers[role]).status_code, 403)

    def test_size_limit_cleans_partial_upload(self):
        from unittest.mock import patch
        with patch("app.MAX_BYTES", 4):
            result = self.client.post("/documents", headers=self.headers["publisher"],
                                      files={"file": ("a.md", b"12345")})
        self.assertEqual(result.status_code, 413)
        self.assertEqual(list((self.root/"space-qa"/"uploads").iterdir()), [])
        self.assertEqual(self.client.get("/documents", headers=self.headers["analyst"]).json()["count"], 0)

    def test_exact_limit_and_duplicate_content(self):
        from unittest.mock import patch
        def upload(name):
            return self.client.post("/documents", headers=self.headers["publisher"],
                                    files={"file": (name, b"same data")})
        with patch("app.MAX_BYTES", 9):
            a, b = upload("a.md"), upload("b.md")
        self.assertEqual((a.status_code, b.status_code), (202, 202))
        self.assertTrue(b.json()["duplicate"])
        for key in ("doc_id","job_id"):
            self.assertEqual(a.json()[key], b.json()[key])

    def test_unaccepted_file_never_enters_queue(self):
        r = self.client.post("/documents", headers=self.headers["publisher"],
                             files={"file": ("notes.xyz", b"test")})
        self.assertEqual(r.status_code, 415)
        self.assertEqual(self.client.get("/documents", headers=self.headers["analyst"]).json()["count"], 0)

    def test_terminal_stream_resume_does_not_wait_or_replay(self):
        import time
        from unittest.mock import patch
        created = self.client.post("/documents", headers=self.headers["publisher"],
                                   files={"file": ("a.md", b"# QA\nTesting resumable streams. " * 16)})
        self.assertEqual(created.status_code, 202)
        job = "/jobs/"+created.json()["job_id"]
        headers = self.headers["analyst"]
        deadline = time.monotonic()+10
        while True:
            current = self.client.get(job, headers=headers).json()
            if current["stage"] in ("ready", "failed", "canceled"):
                break
            self.assertLess(time.monotonic(), deadline)
            time.sleep(.04)
        self.assertEqual(current["stage"], "ready")
        canceled = self.client.post(job+"/cancel", headers=self.headers["publisher"])
        self.assertFalse(canceled.json()["canceled"])
        with patch("events.EventBus.subscribe") as sub, patch("events.EventBus.unsubscribe") as unsub:
            sub.return_value.get.side_effect = AssertionError("terminal job must not wait for a new event")
            for last, count in [("bad", 1), (str(current["seq"]-1), 1), (str(current["seq"]), 0)]:
                stream = self.client.get(job+"/events", headers={**headers, "Last-Event-ID": last})
                self.assertEqual(stream.status_code, 200)
                self.assertEqual(stream.text.count("event: stage"), count)
                self.assertEqual(stream.text.count("event: done"), 1)
            self.assertEqual(unsub.call_count, 3)

    def test_blank_search_rejected(self):
        result = self.client.get("/search", params={"q":"  "}, headers=self.headers["analyst"])
        self.assertEqual(result.status_code, 400)

    def test_workspace_config_is_required(self):
        from unittest.mock import patch
        import os
        from spaces import configured
        with patch.dict(os.environ, {}, clear=True):
            with self.assertRaises(KeyError):
                configured()


class MetricIntegration(unittest.TestCase):
    def test_metric_lifecycle(self):
        members, keys = [], {}
        for space in ("alpha", "beta"):
            for role in ("publisher", "viewer"):
                token, digest = generate()
                members.append(dict(space=space, role=role, sha256=digest))
                keys[space, role] = {"Authorization": "Bearer " + token}

        topic = "MET-05.en"
        path = "/v1/policies/" + topic
        claim = dict(topic=topic, revision=1, month="2026-11",
                     metric="p95_latency", value="125", unit="ms")
        with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
            docs = stack.enter_context(serve(gateway(tmp, members)))

            def read(topic, auth):
                return docs.get("/v1/policies/" + topic, headers={"Authorization": auth})

            agent = stack.enter_context(serve(scoped.create_app(read)))

            def publish(space, version, value):
                publisher = keys[space, "publisher"]
                quote = f"{topic} | 2026-11 | p95_latency | {value} ms"
                docs.headers.update(publisher)
                try:
                    record = ingest(docs, version, quote)
                finally:
                    del docs.headers["Authorization"]
                body = dict(record, expected_revision=version - 1)
                self.assertEqual(docs.post(path, headers=keys[space, "viewer"], json=body).status_code, 403)
                self.assertEqual(docs.post(path, headers=publisher, json=body).status_code, 201)
                return dict(record, page=version + 1, revision=version, topic=topic)

            outcomes = []

            def check(space, reason, source=None, **updates):
                headers = keys[space, "viewer"] if space else {}
                res = agent.post("/v1/grounded/verify-metric", headers=headers, json=dict(claim, **updates))
                self.assertEqual(res.status_code, 200)
                data = res.json()
                self.assertIsNone(data["draft"])
                self.assertEqual(data["reason"], reason)
                self.assertEqual(data["status"], "verified" if source else "review")
                if source:
                    for key, expected in source.items():
                        self.assertEqual(data["source"][key], expected)
                else:
                    self.assertIsNone(data["source"])
                outcomes.append(data["status"])

            check("alpha", "unpublished")
            a1 = publish("alpha", 1, "125")
            b1 = publish("beta", 1, "210")
            self.assertEqual(docs.get(PATH, headers=keys["alpha", "viewer"]).status_code, 404)
            check(None, "evidence_unavailable")
            # Attempt to replace a valid publication with a conflicting 3-page PDF.
            docs.headers.update(keys["alpha", "publisher"])
            try:
                conflict = ingest(docs, 2, a1["quote"], first_page=a1["quote"].replace("125", "210"))
            finally:
                del docs.headers["Authorization"]
            refused = docs.post(path, headers=keys["alpha", "publisher"],
                                json=dict(conflict, expected_revision=1))
            self.assertEqual(refused.status_code, 422)
            self.assertEqual(refused.json()["detail"], "ambiguous_metric")
            live = docs.get(path, headers=keys["alpha", "viewer"]).raise_for_status().json()
            self.assertEqual((live["revision"], live["doc_id"]), (1, a1["doc_id"]))
            check("alpha", "metric_match", a1)
            check("alpha", "metric_missing", month="2026-12")
            check("alpha", "metric_missing", metric="requests", unit="count")
            check("alpha", "unit_mismatch", unit="s")
            check("alpha", "value_mismatch", value="126")
            check("beta", "value_mismatch")
            check("beta", "metric_match", b1, value="210")
            a2 = publish("alpha", 2, "150")
            check("alpha", "stale_revision")
            check("alpha", "value_mismatch", revision=2)
            check("alpha", "metric_match", a2, revision=2, value="150")
            docs.delete("/documents/" + a2["doc_id"], headers=keys["alpha", "publisher"]).raise_for_status()
            check("alpha", "withdrawn", revision=2, value="150")
            check("alpha", "withdrawn")
            check("beta", "metric_match", b1, value="210")
            self.assertEqual(outcomes.count("verified"), 4)
            self.assertEqual(outcomes.count("review"), 11)


if __name__ == "__main__":
    unittest.main()
