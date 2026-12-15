"""Authenticated pipeline API matching docs/API-SPEC.md."""

from __future__ import annotations

import hmac
import os
from pathlib import Path

from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi.responses import JSONResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from pydantic import BaseModel, Field

from .engine import ContractError, NotPublished, Pipeline
from .integrations import index_documents, kafka_records, publish_postgres
from .schemas import SCHEMAS
from .storage import Lake


class StepIn(BaseModel):
    airflow_run_id: str = Field(min_length=1, max_length=250)


def create_app(engine: Pipeline | None = None):
    app = FastAPI(title="Day 28 Data Pipeline")
    app.state.pipeline = engine

    def pipeline():
        if app.state.pipeline is None:
            app.state.pipeline = Pipeline(
                Lake.from_env(),
                Path(os.getenv("CONTRACT_PATH", "/app/contracts/silver.yaml")),
                Path(os.getenv("DOCUMENTS_PATH", "/data/documents.json")),
                kafka_records,
                publish_postgres,
                index_documents,
            )
        return app.state.pipeline

    def authorize(authorization: str | None = Header(default=None)):
        expected = os.environ.get("PIPELINE_TOKEN", "")
        token = (authorization or "").removeprefix("Bearer ")
        if (
            not expected
            or not authorization
            or not authorization.startswith("Bearer ")
            or not hmac.compare_digest(token.encode(), expected.encode())
        ):
            raise HTTPException(401, "valid pipeline bearer token required")

    @app.exception_handler(ContractError)
    async def contract_error(_, exc):
        return JSONResponse(
            {
                "message": "Silver violates the contract; Gold was not published",
                "failed": exc.failed,
            },
            status_code=422,
        )

    @app.exception_handler(NotPublished)
    async def not_published(_, exc):
        return JSONResponse({"detail": str(exc)}, status_code=503)

    @app.get("/health")
    def health():
        return {"status": "ok"}

    @app.get("/metrics")
    def metrics():  # standard scrape endpoint on private networks; same convention as agent-api
        return Response(
            generate_latest(pipeline().registry), media_type=CONTENT_TYPE_LATEST
        )

    @app.post("/steps/{step}", dependencies=[Depends(authorize)])
    def run(step: str, body: StepIn):
        if step not in Pipeline.STEPS:
            raise HTTPException(404, "unknown pipeline step")
        try:
            return pipeline().run(step, body.airflow_run_id)
        except ContractError:
            raise
        except Exception as exc:
            # Never echo DB DSNs, keys, or entire upstream responses into API/logs.
            raise HTTPException(
                503, f"pipeline dependency failed ({type(exc).__name__})"
            ) from None

    @app.get("/publication", dependencies=[Depends(authorize)])
    def publication():
        with pipeline().lock:
            return pipeline().publication()

    @app.get("/facts/{account_id}", dependencies=[Depends(authorize)])
    def facts(account_id: str):
        with pipeline().lock:
            try:
                return pipeline().facts(account_id)
            except KeyError:
                raise HTTPException(404, "account not in published Gold") from None

    @app.get("/gold/region_summary", dependencies=[Depends(authorize)])
    def regions():
        with pipeline().lock:
            return pipeline().regions()

    @app.get("/tables", dependencies=[Depends(authorize)])
    def tables():
        with pipeline().lock:
            return {
                name: {
                    "version": pipeline().lake.version(name),
                    "rows": len(pipeline().lake.read(name)),
                }
                for name in SCHEMAS
            }

    @app.get("/lineage/events", dependencies=[Depends(authorize)])
    def lineage(limit: int = 20):
        with pipeline().lock:
            keys = pipeline().lake.keys("lineage/")[-max(1, min(limit, 100)) :]
            return [pipeline().lake.get(k) for k in reversed(keys)]

    return app


app = create_app()
