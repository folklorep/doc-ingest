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


if __name__ == "__main__":
    unittest.main()
