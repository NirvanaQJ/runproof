"""Local HTTP entry point for persisted fixture and campus RAG experiments."""

import os
from typing import Annotated, Literal
from uuid import UUID, uuid4

from fastapi import Depends, FastAPI, HTTPException, Path, Response
from pydantic import BaseModel, ConfigDict

from . import dispatch, store
from .manifest import verify_frozen
from .reporting import saved_report


class ExperimentInput(BaseModel):
    model_config = ConfigDict(extra="forbid")

    snapshot: dict
    experiment_id: UUID | None = None


def connection():
    dsn = os.environ.get("RUNPROOF_DATABASE_URL")
    if not dsn:
        raise HTTPException(503, "RunProof database is not configured")
    try:
        with store.connect_worker(dsn) as database:
            yield database
    except store.psycopg.Error:
        raise HTTPException(503, "RunProof database or schema is unavailable") from None


Database = Annotated[store.WorkerConnection, Depends(connection)]
JobID = Annotated[int, Path(gt=0, le=2**63 - 1)]
app = FastAPI(title="RunProof", version="1")


def experiment_or_404(database, experiment_id):
    experiment = dispatch.experiment_dispatch(database, experiment_id)
    if experiment is None:
        raise HTTPException(404, "Experiment not found")
    return experiment


def read_job(database, job_id):
    experiment_id = dispatch.job_experiment(database, job_id)
    if experiment_id is None:
        raise HTTPException(404, "Job not found")
    _, result = store.read_experiment(database, experiment_id, job_id=job_id)
    return experiment_id, result["jobs"][0]


@app.get("/health")
def health(database: Database):
    row = database.execute("SELECT max(version) AS version FROM runproof.schema_migration").fetchone()
    if row["version"] != len(store.MIGRATIONS):
        raise HTTPException(503, "RunProof schema version differs from this service")
    return {"status": "ok", "schema_version": row["version"]}


@app.post("/experiments", status_code=201)
def create_experiment(body: ExperimentInput, response: Response, database: Database):
    try:
        snapshot = verify_frozen(body.snapshot)
    except (ValueError, RecursionError) as error:
        raise HTTPException(422, str(error)) from None
    if snapshot["manifest"]["adapter"] == "repofix":
        raise HTTPException(422, "Run RepoFix experiments through the host CLI")
    experiment_id = body.experiment_id or uuid4()
    try:
        result = store.create_experiment(database, experiment_id, snapshot, draft=True)
    except ValueError as error:
        raise HTTPException(409, str(error)) from None
    if not result["created"]:
        response.status_code = 200
    experiment = dispatch.experiment_dispatch(database, experiment_id)
    return {**result, "dispatch": experiment["dispatch"], "job_ids": dispatch.experiment_job_ids(database, experiment_id)}


@app.post("/experiments/{experiment_id}/start", status_code=202)
def start_experiment(experiment_id: UUID, database: Database, allow_external: bool = False):
    experiment = experiment_or_404(database, experiment_id)
    if experiment["dispatch"] == "manual":
        raise HTTPException(409, "This experiment was enqueued for the CLI")
    if experiment["adapter"] == "campus-rag":
        if os.environ.get("RUNPROOF_ENABLE_RAG") != "1":
            raise HTTPException(409, "Campus RAG dispatch is disabled")
        if not allow_external:
            raise HTTPException(409, "Campus RAG start requires allow_external=true")
    changed = dispatch.start_experiment(database, experiment_id)
    return {"experiment_id": str(experiment_id), "dispatch": "started", "changed": changed}


@app.get("/jobs/{job_id}")
def job_status(job_id: JobID, database: Database):
    experiment_id, job = read_job(database, job_id)
    return {"experiment_id": str(experiment_id), **job}


@app.post("/jobs/{job_id}/cancel")
def cancel_job(job_id: JobID, database: Database):
    experiment_id, job = read_job(database, job_id)
    return store.cancel_job(database, experiment_id, job["task_id"])


@app.get("/experiments/{experiment_id}/report")
def report(experiment_id: UUID, database: Database, format: Literal["csv", "html"] = "html"):
    experiment_or_404(database, experiment_id)
    try:
        content = saved_report(database, experiment_id, format)
    except (OSError, ValueError) as error:
        raise HTTPException(409, str(error)) from None
    return Response(content, media_type={"csv": "text/csv", "html": "text/html"}[format])
