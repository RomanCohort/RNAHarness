"""Loopback HTTP surface for the synthetic project worker."""

from __future__ import annotations

import asyncio
import json
import sqlite3
import time
from typing import Annotated, Literal

from fastapi import Depends, FastAPI, Header, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response, StreamingResponse
from pydantic import BaseModel, ConfigDict, Field

from ..compute.scheduler import Resources
from ..orchestration import IdempotencyConflict
from .access import AccessDenied, InvalidToken
from .artifacts import CorruptArtifact, StorageUnavailable
from .knowledge import InvalidKnowledgeRequest
from .store import CursorExpired, ProjectStore, UnsupportedResources
from .transfers import TransferConflict


class ResourceRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    cpu_cores: int = Field(default=1, ge=1, le=64)
    gpu_count: int = Field(default=0, ge=0, le=1)


class Submission(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    tool: Literal["demo.checksum"]
    input_refs: list[Annotated[str, Field(pattern=r"^art_demo_[0-9]{3}@[0-9]+$", max_length=64)]] = Field(
        min_length=1, max_length=1
    )
    resources: ResourceRequest = Field(default_factory=ResourceRequest)
    priority: Literal["P2"] = "P2"
    timeout_seconds: int = Field(default=300, ge=300, le=300)


ObjectId = Annotated[str, Field(pattern=r"^[a-f0-9]{32}$")]
Checksum = Annotated[str, Field(pattern=r"^[a-f0-9]{64}$")]


class TransferRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    authorization_id: ObjectId


class TransferDecision(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    manifest_digest: Checksum


class TransferReceipt(TransferDecision):
    artifact_id: ObjectId
    artifact_digest: Checksum


class DocumentSearch(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    query: str = Field(min_length=2, max_length=80)
    limit: int = Field(default=10, ge=1, le=20)


class DocumentSummary(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    document_ids: list[ObjectId] = Field(min_length=1, max_length=8)
    session_id: ObjectId | None = None


class DocumentExport(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


def bearer(authorization: Annotated[str | None, Header()] = None) -> str:
    scheme, _, token = (authorization or "").partition(" ")
    if scheme.lower() != "bearer" or not token:
        raise InvalidToken
    return token


Token = Annotated[str, Depends(bearer)]
Key = Annotated[str, Header(alias="Idempotency-Key", pattern=r"^[A-Za-z0-9._:-]{1,128}$")]


def create_app(store: ProjectStore) -> FastAPI:
    app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)

    @app.exception_handler(InvalidToken)
    async def unauthenticated(request: Request, exc: InvalidToken):
        return JSONResponse(
            {"error": "unauthorized"}, 401, headers={"WWW-Authenticate": "Bearer", "Cache-Control": "no-store"}
        )

    @app.exception_handler(AccessDenied)
    async def not_found(request: Request, exc: AccessDenied):
        return JSONResponse({"error": "not_found"}, 404, headers={"Cache-Control": "no-store"})

    @app.exception_handler(InvalidKnowledgeRequest)
    @app.exception_handler(UnsupportedResources)
    @app.exception_handler(RequestValidationError)
    async def invalid_request(
        request: Request, exc: RequestValidationError | UnsupportedResources | InvalidKnowledgeRequest
    ):
        return JSONResponse({"error": "invalid_request"}, 422, headers={"Cache-Control": "no-store"})

    @app.exception_handler(IdempotencyConflict)
    async def conflict(request: Request, exc: IdempotencyConflict):
        return JSONResponse({"error": "idempotency_conflict"}, 409)

    @app.exception_handler(CursorExpired)
    async def reset_cursor(request: Request, exc: CursorExpired):
        return JSONResponse({"error": "snapshot_required"}, 409)

    @app.exception_handler(TransferConflict)
    async def transfer_conflict(request: Request, exc: TransferConflict):
        return JSONResponse({"error": "transfer_conflict"}, 409, headers={"Cache-Control": "no-store"})

    @app.exception_handler(sqlite3.Error)
    async def ledger_unavailable(request: Request, exc: sqlite3.Error):
        # A receipt must not leave the core if its authorization audit could not commit.
        return JSONResponse({"error": "ledger_unavailable"}, 503, headers={"Cache-Control": "no-store"})

    @app.exception_handler(StorageUnavailable)
    async def unavailable(request: Request, exc: StorageUnavailable):
        return JSONResponse({"error": "artifact_storage_unavailable"}, 503, headers={"Cache-Control": "no-store"})

    @app.exception_handler(CorruptArtifact)
    async def invalid_artifact(request: Request, exc: CorruptArtifact):
        return JSONResponse({"error": "artifact_integrity_failed"}, 500, headers={"Cache-Control": "no-store"})

    @app.post("/v1/projects/{project}/tasks", status_code=202)
    def submit(project: str, body: Submission, token: Token, key: Key):
        resources = Resources(body.resources.cpu_cores, body.resources.gpu_count)
        return {"task_id": store.submit(token, project, key, body.input_refs[0], resources=resources)}

    @app.get("/v1/projects/{project}/tasks")
    def snapshot(project: str, token: Token):
        return JSONResponse(store.snapshot(token, project), headers={"Cache-Control": "no-store"})

    @app.get("/v1/tasks/{task_id}")
    def task(task_id: str, token: Token):
        return JSONResponse(store.task(token, task_id), headers={"Cache-Control": "no-store"})

    @app.post("/v1/tasks/{task_id}/cancel")
    def cancel(task_id: str, token: Token):
        state = store.cancel(token, task_id)
        return JSONResponse({"task_id": task_id, "state": state}, 202 if state == "cancel_requested" else 200)

    @app.get("/v1/artifacts/{artifact_id}")
    def artifact(artifact_id: str, token: Token):
        content, _ = store.artifact(token, artifact_id)
        return Response(content, media_type="application/json", headers={"Cache-Control": "no-store"})

    @app.get("/v1/artifacts/{artifact_id}/lineage")
    def lineage(artifact_id: str, token: Token):
        return JSONResponse(
            store.artifact(token, artifact_id, operation="lineage")[1], headers={"Cache-Control": "no-store"}
        )

    def private(value: dict) -> JSONResponse:
        return JSONResponse(value, headers={"Cache-Control": "no-store"})

    @app.post("/v1/projects/{project}/knowledge/search")
    def search(project: str, body: DocumentSearch, token: Token):
        return private(store.knowledge.search(token, project, body.query, body.limit))

    @app.get("/v1/projects/{project}/knowledge/documents/{document_id}")
    def document(project: str, document_id: ObjectId, token: Token):
        return private(store.knowledge.document(token, project, document_id))

    @app.post("/v1/projects/{project}/knowledge/documents/{document_id}/export")
    def export(project: str, document_id: ObjectId, body: DocumentExport, token: Token):
        return private(store.knowledge.document(token, project, document_id, export=True))

    @app.post("/v1/projects/{project}/knowledge/summaries")
    def summarize(project: str, body: DocumentSummary, token: Token):
        return private(store.knowledge.summarize(token, project, body.document_ids, body.session_id))

    @app.get("/v1/projects/{project}/knowledge/{kind}/{key}")
    def history(project: str, kind: Literal["summaries", "sessions", "citations"], key: ObjectId, token: Token):
        return private(store.knowledge.history(token, project, kind, key))

    @app.post("/v1/projects/{project}/transfers")
    def request_transfer(project: str, body: TransferRequest, token: Token):
        return private(store.transfers.request(token, project, body.authorization_id))

    @app.get("/v1/transfers/{case}")
    def view_transfer(case: str, token: Token):
        return private(store.transfers.view(token, case))

    @app.post("/v1/transfers/{case}/approve")
    def approve_transfer(case: str, body: TransferDecision, token: Token):
        return private(store.transfers.approve(token, case, body.manifest_digest))

    @app.post("/v1/transfers/{case}/revoke")
    def revoke_transfer(case: str, body: TransferDecision, token: Token):
        return private(store.transfers.revoke(token, case, body.manifest_digest))

    @app.post("/v1/transfers/{case}/receipt")
    def accept_transfer(case: str, body: TransferReceipt, token: Token):
        return private(store.transfers.evidence(token, case, operation="accept", **body.model_dump()))

    @app.get("/v1/transfers/{case}/artifacts/{artifact_id}")
    def delegated_receipt(case: str, artifact_id: str, token: Token):
        data = store.transfers.evidence(token, case, artifact_id, operation="download")
        return Response(data, media_type="application/json", headers={"Cache-Control": "no-store"})

    @app.get("/v1/transfers/{case}/artifacts/{artifact_id}/lineage")
    def delegated_lineage(case: str, artifact_id: str, token: Token):
        return private(store.transfers.evidence(token, case, artifact_id, operation="lineage"))

    @app.get("/v1/projects/{project}/events")
    async def events(request: Request, project: str, token: Token, last_event_id: Annotated[str, Header()] = "0"):
        grant, cursor = await asyncio.to_thread(store.open_stream, token, project, last_event_id)

        async def stream(after: int):
            yield ": connected\n\n"
            last_ping = time.monotonic()
            while not await request.is_disconnected():
                try:
                    item = await asyncio.to_thread(store.next_event, token, project, grant, after)
                except (InvalidToken, AccessDenied):
                    return
                if item:
                    after = item.pop("seq")
                    event_id = item.pop("event_id")
                    kind = item.pop("event_type")
                    yield f"id: {event_id}\nevent: {kind}\ndata: {json.dumps(item)}\n\n"
                else:
                    if time.monotonic() - last_ping >= 15:
                        yield ": ping\n\n"
                        last_ping = time.monotonic()
                    await asyncio.sleep(0.2)

        return StreamingResponse(
            stream(cursor),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-store, no-transform",
                "X-Accel-Buffering": "no",
            },
        )

    return app
