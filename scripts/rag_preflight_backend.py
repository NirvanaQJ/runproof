"""Run or inspect a private copy of the fixed campus RAG backend."""

import hashlib
from importlib.metadata import version
import json
import os
from pathlib import Path
import socket
import sys
from threading import Lock
from urllib.parse import urlsplit

USAGE_FIELDS = ("prompt_tokens", "completion_tokens", "total_tokens")


def token_usage(payload):
    usage = payload.get("usage") if isinstance(payload, dict) else None
    if not isinstance(usage, dict):
        return None
    return {name: usage[name] for name in USAGE_FIELDS
            if type(usage.get(name)) is int and usage[name] >= 0} or None


def configure_provider(settings, config, fixture, allowed_host=None):
    if fixture:
        return {"embedding": (fixture, "local-embedding"), "completion": (fixture, "local-completion")}
    from dotenv import dotenv_values

    values = dotenv_values(config, interpolate=False)
    models = {"LLM_MODEL": settings.LLM_MODEL, "EMBEDDING_MODEL": settings.EMBEDDING_MODEL}
    if any(values.get(name) and values[name] != expected for name, expected in models.items()):
        raise ValueError("provider configuration does not match the frozen models")
    providers = {
        "embedding": (values.get("EMBEDDING_BASE_URL") or settings.EMBEDDING_BASE_URL,
                      values.get("EMBEDDING_API_KEY") or values.get("LLM_API_KEY")),
        "completion": (values.get("LLM_BASE_URL"), values.get("LLM_API_KEY")),
    }
    for url, key in providers.values():
        address = urlsplit(url or "")
        if (address.scheme != "https" or not address.hostname or address.username is not None
                or address.query or address.fragment or not key):
            raise ValueError("live preflight requires HTTPS provider base URLs and provider keys")
        if allowed_host and (address.hostname != allowed_host or address.port not in (None, 443)):
            raise ValueError("provider destination differs from the approved HTTPS host")
    return providers


def limited_client(base_url, key, operation, limit, ledger, transport_timeout, model, single_embedding=False):
    from httpx import Client
    from openai import OpenAI

    endpoint = {"embedding": "embeddings", "completion": "chat/completions"}[operation]
    expected_url = f"{base_url.rstrip('/')}/{endpoint}"
    lock = Lock()
    used = 0

    def send(request):
        nonlocal used
        with lock:
            if str(request.url) != expected_url or request.method != "POST" or used >= limit:
                raise RuntimeError(f"{operation} request blocked by preflight limit")
            payload = json.loads(request.content)
            budget_ok = (payload.get("max_tokens") == 1000 if operation == "completion"
                         else not single_embedding or (isinstance(payload.get("input"), list)
                                                       and len(payload["input"]) == 1))
            if payload.get("model") != model or not budget_ok:
                raise RuntimeError(f"{operation} request differs from the frozen model or token budget")
            used += 1
            request.extensions["preflight_index"] = used
            with ledger.open("a", encoding="utf-8") as output:
                output.write(json.dumps({"event": "dispatch", "operation": operation, "index": used}) + "\n")

    def receive(response):
        usage = None
        if response.status_code == 200:
            response.read()
            try:
                usage = token_usage(response.json())
            except ValueError:
                pass
        with lock, ledger.open("a", encoding="utf-8") as output:
            output.write(json.dumps({"event": "response", "operation": operation,
                                     "index": response.request.extensions["preflight_index"],
                                     "status": response.status_code, "usage": usage}) + "\n")

    transport = Client(trust_env=False, follow_redirects=False, event_hooks={"request": [send], "response": [receive]})
    return OpenAI(api_key=key, base_url=base_url, http_client=transport, max_retries=0, timeout=transport_timeout)


def inspect():
    from config import settings
    from database import Document, QueryHistory, SessionLocal
    from document_processor import split_text_into_chunks
    from vector_store import vector_store

    with SessionLocal() as session:
        documents = [{"id": doc.id, "title": doc.title, "url": doc.original_url, "body": doc.content,
                      "chunk_count": doc.chunk_count, "expected_chunks": split_text_into_chunks(doc.content)}
                     for doc in session.query(Document).order_by(Document.id)]
        queries = [item.question for item in session.query(QueryHistory).order_by(QueryHistory.id)]
    index = vector_store.collection.get(include=["documents", "metadatas", "embeddings"])
    chunks = [
        {"id": identifier, "metadata": metadata, "body_sha256": hashlib.sha256(body.encode()).hexdigest(),
         "dimensions": len(embedding), "embedding_sha256": hashlib.sha256(embedding.tobytes()).hexdigest()}
        for identifier, metadata, body, embedding
        in zip(index["ids"], index["metadatas"], index["documents"], index["embeddings"], strict=True)
    ]
    print(json.dumps({"documents": documents, "chunks": sorted(chunks, key=lambda chunk: chunk["id"]),
                      "queries": queries, "embedding_dimensions": settings.EMBEDDING_DIMENSION}))


def sample_embedding():
    from vector_store import vector_store

    index = vector_store.collection.get(include=["embeddings"])
    first = index["ids"].index(min(index["ids"]))
    print(json.dumps(index["embeddings"][first].tolist(), allow_nan=False))


def serve(phase, fixture, provider_config, limits):
    from datetime import timedelta

    import uvicorn
    from auth import create_access_token
    from config import settings
    from database import SessionLocal, User, UserRole, init_db
    from main import app
    from rag_service import rag_service
    from vector_store import vector_store

    providers = configure_provider(settings, provider_config, fixture, limits.get("provider_host"))
    ledger = Path(f"{phase}-provider.jsonl")
    timeout = limits["timeout_ms"] / 1000
    vector_store.embedding_client = limited_client(*providers["embedding"], "embedding", limits["embedding"],
                                                   ledger, timeout, settings.EMBEDDING_MODEL,
                                                   single_embedding=phase == "holdout")
    rag_service.client = limited_client(*providers["completion"], "completion", limits["completion"], ledger, timeout,
                                       settings.LLM_MODEL)
    init_db()
    role = UserRole.ADMIN if phase == "import" else UserRole.STUDENT
    with SessionLocal() as session:
        user = User(username=f"runproof-{phase}", role=role, hashed_password="unusable")
        session.add(user)
        session.commit()
        token = create_access_token({"sub": str(user.id)}, timedelta(hours=1))
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        bootstrap = {"port": listener.getsockname()[1], "token": token,
                     "versions": {name: version(name) for name in ("openai", "chromadb", "uvicorn", "fastapi")}}
        handoff = Path("bootstrap.tmp")
        handoff.write_text(json.dumps(bootstrap), encoding="utf-8")
        handoff.replace("bootstrap.json")
        uvicorn.Server(uvicorn.Config(app, log_level="warning", access_log=False)).run(sockets=[listener])


if __name__ == "__main__":
    # The only application imports come from the copied, hash-checked backend.
    os.umask(0o077)
    sys.path.insert(0, str(Path("backend").resolve()))
    mode = sys.argv[1]
    if mode == "inspect":
        inspect()
    elif mode == "sample-embedding":
        sample_embedding()
    else:
        try:
            serve(mode, sys.argv[2] or None, sys.argv[3] or None, json.loads(sys.argv[4]))
        except (OSError, ValueError) as error:
            sys.exit(f"backend startup failed ({type(error).__name__})")
