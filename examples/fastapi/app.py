"""A local development grant issuer for a single configured room."""

import os
from contextlib import asynccontextmanager
from pathlib import Path
from uuid import uuid4

from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.responses import FileResponse

from dtelecom_server import CloudApiError, CloudClient


@asynccontextmanager
async def lifespan(app: FastAPI):
    async with CloudClient() as cloud:
        app.state.cloud = cloud
        app.state.room = os.environ["DTELECOM_EXAMPLE_ROOM"]
        yield


app = FastAPI(lifespan=lifespan)


@app.post("/token")
async def create_token(request: Request, response: Response) -> dict:
    try:
        grant = await request.app.state.cloud.create_token(
            request.app.state.room, uuid4().hex, ttl="5m"
        )
    except CloudApiError as exc:
        raise HTTPException(exc.status, exc.code) from exc
    response.headers["Cache-Control"] = "no-store"
    return grant.client_fields()


EXAMPLE = Path(__file__).parent


@app.get("/", response_class=FileResponse)
async def index():
    return FileResponse(EXAMPLE / "index.html")


@app.get("/client.js", response_class=FileResponse)
async def client_bundle():
    return FileResponse(
        EXAMPLE / "node_modules/@dtelecom/livekit-client/dist/livekit-client.umd.js",
        media_type="text/javascript",
    )
