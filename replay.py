"""Exercise two real HTTP applications on loopback with temporary databases and synthetic PDFs."""
import argparse
import gc
from contextlib import ExitStack
from contextlib import contextmanager
import json
import os
from pathlib import Path
import socket
from tempfile import TemporaryDirectory
import threading
import time

import httpx
import pymupdf
import uvicorn


@contextmanager
def serve(app):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        server = uvicorn.Server(uvicorn.Config(app, log_level="error", access_log=False,
                                              loop="asyncio", http="h11"))
        thread = threading.Thread(target=server.run, kwargs={"sockets": [sock]}, daemon=True)
        thread.start()
        try:
            end = time.monotonic()+20
            while not server.started:
                if not thread.is_alive() or time.monotonic() > end:
                    raise RuntimeError("Local service failed to start")
                time.sleep(.03)
            with httpx.Client(base_url=f"http://127.0.0.1:{sock.getsockname()[1]}",
                              timeout=10, trust_env=False) as client:
                yield client
        finally:
            server.should_exit = True
            thread.join(12)
            if thread.is_alive():
                raise RuntimeError("Server did not exit")


def ingest(client, n, quote, *, first_page=None):
    with pymupdf.open() as pdf:
        for page in range(1, n+2):
            content = quote if page == n+1 else "Example service handbook. Fictional data only."
            if page == 1 and first_page is not None:
                content = first_page
            pdf.new_page().insert_text((55, 90), content)
        data = pdf.tobytes()
    upload = client.post("/documents", files={"file": (f"receipt-v{n}.pdf", data, "application/pdf")})
    upload.raise_for_status()
    item = upload.json()
    end = time.monotonic()+20
    while time.monotonic() < end:
        job = client.get("/jobs/"+item["job_id"]).raise_for_status().json()
        if job["stage"] == "ready":
            break
        if job["stage"] in ("failed", "canceled"):
            raise ValueError(job["stage"])
        time.sleep(.05)
    else:
        raise TimeoutError("ingestion")
    hits = client.get("/search", params={"q": quote, "top_k": 10}).raise_for_status().json()["hits"]
    match = next(h for h in hits if h["doc_id"] == item["doc_id"] and quote in h["text"])
    if match["page"] != n+1:
        raise AssertionError("Wrong PDF page")
    return dict(doc_id=item["doc_id"], chunk_index=match["chunk_index"], quote=quote)


def exercise(docs, agent):
    stages = []
    path = "/v1/policies/OPS-05.en"
    question = "Export an electronic receipt"
    prompt = {"question": question}

    def run(label, expected, draft=None):
        endpoint = "check" if draft else "preview"
        r = agent.post("/v1/grounded/"+endpoint, json=draft or prompt).raise_for_status().json()
        if r["reason"] != expected:
            raise AssertionError((label, r))
        if r["status"] == "review" and (r["source"] is not None or r["draft"] is not None):
            raise AssertionError("Unexpected draft after refusal")
        evidence = r["source"] or (draft or {}).get("source") or {}
        snapshot = docs.get(path)
        active = snapshot.json() if snapshot.status_code == 200 else None
        card = dict(file=active["name"], page=active["page"], revision=active["revision"],
                    quote=active["quote"]) if active else None
        stages.append({"current": card, "submitted": bool(draft), "step": label, "status": r["status"], "reason": r["reason"],
                       "revision": evidence.get("revision"), "page": evidence.get("page"),
                       "file": evidence.get("name"), "quote": (draft or r)["draft"]})
        return dict(prompt, source=r["source"], draft=r["draft"])

    def publish(item, rev):
        release = docs.post(path, json=dict(item, expected_revision=rev))
        if release.status_code != 201 or release.json()["revision"] != rev+1:
            raise AssertionError(release.text)

    first = ingest(docs, 1, "Open History and choose Export receipt.")
    second = ingest(docs, 2, "Open Documents and select Download receipt.")
    run("unpublished", "unpublished")
    publish(first, 0)
    v1 = run("draft_v1", "current_excerpt")
    run("verify_v1", "current_excerpt", v1)
    run("altered_text", "citation_mismatch", dict(v1, draft="A different instruction."))
    run("altered_page", "citation_mismatch", dict(v1, source=dict(v1["source"], page=1)))
    publish(second, 1)
    run("stale_v1", "stale_revision", v1)
    v2 = run("draft_v2", "current_excerpt")
    run("verify_v2", "current_excerpt", v2)
    publish(first, 2)
    run("rollback_v1", "stale_revision", v1)
    v3 = run("draft_v3", "current_excerpt")
    run("verify_v3", "current_excerpt", v3)
    docs.delete("/documents/"+first["doc_id"]).raise_for_status()
    run("withdrawn", "withdrawn", v3)
    run("no_fallback", "withdrawn")
    if [x["revision"] for x in docs.get(path+"/history").json()] != [3, 2, 1]:
        raise AssertionError("Wrong publication history")
    return {"question": question, "cases": stages}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--write", action="store_true")
    args = parser.parse_args()
    with TemporaryDirectory() as tmp, ExitStack() as cleanup:
        cleanup.callback(gc.collect)
        os.environ.update(INGEST_DATA=tmp, INGEST_DB=str(Path(tmp)/"isolated.db"),
                          INGEST_UPLOADS=str(Path(tmp)/"files"), INGEST_WORK=str(Path(tmp)/"scratch"),
                          INGEST_FAULT_RATE="0", INGEST_THREADS="1")
        import app
        import desk  # core.py resolves AGENT_CORE before this import
        with serve(app.app) as docs:
            def read(topic):
                return docs.get("/v1/policies/"+topic)
            with serve(desk.create_app(Path(tmp)/"desk.db", reader=read)) as agent:
                data = exercise(docs, agent)

    print([(r["step"], r["status"]) for r in data["cases"]])
    if args.write:
        root = Path(__file__).resolve().parent
        (root/"replay.json").write_text(json.dumps(data, ensure_ascii=False, indent=2)+"\n",
                                         encoding="utf8", newline="\n")
        page = (root/"replay.template").read_text(encoding="utf8")
        page = page.replace("__REPORT__", json.dumps(data, ensure_ascii=False).replace("<", "\\u003c"))
        (root/"replay.html").write_text(page, encoding="utf8", newline="\n")


if __name__ == "__main__":
    main()
