"""Publish a reviewed excerpt, never an arbitrary search result. Local prototype."""
import hashlib
import json
from typing import Annotated

from fastapi import APIRouter, HTTPException, Path
from pydantic import BaseModel, ConfigDict, Field

Topic = Annotated[str, Path(pattern=r"^[A-Za-z0-9_-]{1,50}\.(zh|en)$")]


class Publication(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    doc_id: str = Field(min_length=1, max_length=80)
    chunk_index: int = Field(ge=0, le=10**8)
    quote: str = Field(min_length=4, max_length=800)
    expected_revision: int = Field(ge=0, le=10**9)


def fingerprint(row):
    data = [row[k] for k in ("doc_id", "sha256", "idx", "page", "text")]
    return hashlib.sha256(json.dumps(data, ensure_ascii=False).encode()).hexdigest()


def current(conn, topic):
    # Select the newest revision BEFORE checking availability. Deleting it must
    # not make a retired version current again. One SQL snapshot avoids torn reads.
    row = conn.execute("""
        SELECT p.*, c.text, c.page, d.name, d.status, d.deleted, d.sha256
        FROM publications p LEFT JOIN documents d ON d.id=p.doc_id
        LEFT JOIN chunks c ON c.doc_id=p.doc_id AND c.idx=p.idx
        WHERE p.topic=? ORDER BY p.revision DESC LIMIT 1
    """, (topic,)).fetchone()
    if row is None:
        raise HTTPException(404, "unpublished")
    if row["deleted"] or row["status"] != "ready" or row["text"] is None:
        raise HTTPException(410, "withdrawn")
    if fingerprint(row) != row["digest"]:
        raise HTTPException(409, "index_changed")
    quote = row["text"][row["start_offset"]:row["end_offset"]]
    return dict(topic=topic, revision=row["revision"], doc_id=row["doc_id"],
                name=row["name"], page=row["page"], chunk_index=row["idx"],
                sha256=row["sha256"], digest=row["digest"], quote=quote)


def publish(conn, topic, item):
    # Validate content, compare version and append the audit row atomically.
    with conn:
        conn.execute("BEGIN IMMEDIATE")
        rev = conn.execute("SELECT COALESCE(MAX(revision),0) FROM publications WHERE topic=?",
                           (topic,)).fetchone()[0]
        if rev != item.expected_revision:
            raise HTTPException(409, {"reason": "revision_conflict", "current": rev})
        row = conn.execute("""
            SELECT c.*, d.sha256 FROM chunks c JOIN documents d ON c.doc_id=d.id
            WHERE c.doc_id=? AND c.idx=? AND d.status='ready' AND d.deleted=0
        """, (item.doc_id, item.chunk_index)).fetchone()
        if row is None:
            raise HTTPException(409, "not_ready_or_missing")
        text = row["text"]
        offset = text.index("】\n")+2 if text.startswith("【") and "】\n" in text else 0
        start = text.find(item.quote, offset)
        if start < 0 or row["text"].find(item.quote, start+1) != -1:
            raise HTTPException(422, "quote_must_occur_once_in_chunk")
        conn.execute("""
            INSERT INTO publications(topic,revision,doc_id,idx,start_offset,end_offset,digest)
            VALUES(?,?,?,?,?,?,?)
        """, (topic, rev+1, item.doc_id, item.chunk_index, start,
              start+len(item.quote), fingerprint(row)))
        return current(conn, topic)


def routes(get_db):
    api = APIRouter(prefix="/v1/policies", tags=["reviewed evidence"])

    @api.post("/{topic}", status_code=201)
    def release(topic: Topic, item: Publication):
        return publish(get_db()._conn(), topic, item)

    @api.get("/{topic}")
    def read(topic: Topic):
        return current(get_db()._conn(), topic)

    @api.get("/{topic}/history")
    def history(topic: Topic):
        rows = get_db()._conn().execute("""
            SELECT revision,doc_id,idx AS chunk_index,digest,created_at
            FROM publications WHERE topic=? ORDER BY revision DESC LIMIT 100
        """, (topic,))
        return [dict(row) for row in rows]

    return api
