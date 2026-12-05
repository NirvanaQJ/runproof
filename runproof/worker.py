"""Execute one trusted adapter in a process bounded by the CLI deadline."""

import http.client
import json
import os
import sys
import time
from urllib.parse import urlsplit

from .manifest import parse_json

RAG_ASK_PATH = "/api/qa/ask"
MAX_RESPONSE_BYTES = 1024 * 1024


def failure(code, **details):
    return {"output": None, "error": {"code": code, **details}}


def fixture_lookup(task_input):
    time.sleep(task_input["delay_ms"] / 1000)
    values = {"status": "ready", "version": "1"}
    key = task_input["key"]
    if key not in values:
        return failure("FIXTURE_KEY_NOT_FOUND")
    return {"output": {"key": key, "value": values[key]}, "error": None}


def campus_rag(task_input):
    base_url = os.environ.get("RUNPROOF_RAG_BASE_URL", "")
    token = os.environ.get("RUNPROOF_RAG_TOKEN", "")
    if not base_url or not token or any(character.isspace() for character in token):
        return failure("RAG_CONFIGURATION")
    try:
        origin = urlsplit(base_url)
        if (origin.scheme not in {"http", "https"} or not origin.hostname
                or origin.username is not None or origin.path not in {"", "/"}
                or origin.query or origin.fragment):
            return failure("RAG_CONFIGURATION")
        connection_class = (http.client.HTTPSConnection if origin.scheme == "https"
                            else http.client.HTTPConnection)
        connection = connection_class(origin.hostname, origin.port)
    except ValueError:
        return failure("RAG_CONFIGURATION")

    try:
        connection.request(
            "POST", RAG_ASK_PATH, body=json.dumps(task_input).encode("ascii"),
            headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json",
                     "Accept": "application/json"},
        )
        response = connection.getresponse()
        if response.status != 200:
            return failure("RAG_HTTP_STATUS", status=response.status)
        body = response.read(MAX_RESPONSE_BYTES + 1)
    except (OSError, http.client.HTTPException, ValueError):
        return failure("RAG_TRANSPORT")
    finally:
        connection.close()
    if len(body) > MAX_RESPONSE_BYTES:
        return failure("RAG_RESPONSE_TOO_LARGE")
    try:
        payload = parse_json(body)
        if not isinstance(payload, dict) or not isinstance(payload.get("answer"), str):
            return failure("RAG_RESPONSE_FORMAT")
        sources = payload.get("sources")
        if not isinstance(sources, list) or any(
            not isinstance(source, dict) or type(source.get("doc_id")) is not int
            for source in sources
        ):
            return failure("RAG_RESPONSE_FORMAT")
        # Reject non-finite JSON numbers, including exponents that overflow on parsing.
        json.dumps(payload, allow_nan=False)
    except (ValueError, RecursionError):
        return failure("RAG_RESPONSE_FORMAT")

    # Source IDs identify returned documents. The answer's inline numbers can refer to chunks.
    return {
        "output": {
            "answer": payload["answer"],
            "source_ids": list(dict.fromkeys(source["doc_id"] for source in sources)),
            "response": payload,
        },
        "error": None,
    }


if __name__ == "__main__":
    request = parse_json(sys.stdin.buffer.read())
    adapter = {"fixture": fixture_lookup, "campus-rag": campus_rag}[request["adapter"]]
    print(json.dumps(adapter(request["input"]), allow_nan=False))
