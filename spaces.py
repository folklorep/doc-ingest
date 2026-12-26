"""Local workspace gateway. Select the entire runtime before parsing the request body."""
from contextlib import AsyncExitStack, asynccontextmanager
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import secrets

from fastapi import FastAPI
from starlette.responses import JSONResponse
from app import create_app

POLICY = re.compile(r"/v1/policies/(?:OPS|MET)-0[1-6]\.(?:en|zh)")
RAW = re.compile(r"/(?:documents(?:/d_[a-f0-9]+)?|search|jobs/j_[a-f0-9]+(?:/events)?)")


def authorize(role, method, path):
    if role == "publisher":
        return True
    if method != "GET":
        return False
    return bool(POLICY.fullmatch(path) or role == "analyst" and RAW.fullmatch(path))


def generate():
    """Return an ephemeral credential and its configuration digest."""
    token = secrets.token_urlsafe(32)
    return token, sha256(token.encode()).hexdigest()


def gateway(root, members):
    if not isinstance(members, list) or not members:
        raise ValueError("Supply a nonempty workspace membership list")
    runtimes, access = {}, {}
    for item in members:
        space, role, digest = (item[k] for k in ("space", "role", "sha256"))
        if (not re.fullmatch("[a-z][a-z0-9_-]{0,31}", space)
                or role not in ("viewer", "analyst", "publisher")
                or not re.fullmatch("[0-9a-f]{64}", digest) or digest in access):
            raise ValueError("Invalid membership or duplicate credential")
        access[digest] = (space, role)
        if space not in runtimes:
            base = Path(root) / ("space-" + space)
            runtimes[space] = create_app(base/"index.db", base/"uploads", base/"scratch")

    @asynccontextmanager
    async def lifespan(_):
        async with AsyncExitStack() as stack:
            for service in runtimes.values():
                await stack.enter_async_context(service.router.lifespan_context(service))
            yield

    manager = FastAPI(lifespan=lifespan)

    async def serve(scope, receive, send):
        if scope["type"] == "lifespan":
            return await manager(scope, receive, send)
        if scope["type"] == "websocket":
            return await send({"type":"websocket.close", "code":1008})

        async def private(message):
            if message["type"] == "http.response.start":
                message["headers"] = list(message["headers"]) + [(b"cache-control", b"private, no-store"),
                                                               (b"x-content-scope", b"workspace")]
            await send(message)

        auth = [v for k,v in scope["headers"] if k.lower() == b"authorization"]
        identity = None
        if len(auth) == 1 and re.fullmatch(rb"Bearer [A-Za-z0-9_-]{40,128}", auth[0]):
            identity = access.get(sha256(auth[0][7:]).hexdigest())
        if not identity:
            return await JSONResponse({"error":"authentication_required"}, 401,
                headers={"WWW-Authenticate":"Bearer"})(scope, receive, private)
        space, role = identity
        if not authorize(role, scope["method"], scope["path"]):
            return await JSONResponse({"error":"forbidden"}, 403)(scope, receive, private)
        clean = dict(scope, headers=[(k,v) for k,v in scope["headers"] if k.lower()!=b"authorization"])
        return await runtimes[space](clean, receive, private)
    return serve


def configured():
    # Explicit factory. A missing config must never start the single-user application.
    config = json.loads(Path(os.environ["INGEST_MEMBERS"]).read_text(encoding="utf-8-sig"))
    return gateway(Path(os.environ["INGEST_SPACES"]), config)
