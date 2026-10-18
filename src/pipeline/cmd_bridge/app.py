"""HTTP-Schicht der Befehls-Bridge: FastAPI, ein Endpunkt ``POST /commands``.

Der Body wird erst nach der Prüfung des Tokens gelesen und geprüft (``CommandBridge``),
damit eine Anfrage ohne Token nie ``400`` statt ``401`` bekommt. Ohne OpenAPI-Seiten
und ohne CORS: Aufrufer ist nur das Grafana-Backend im Compose-Netz (ADR 0011, E).
"""

from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from starlette.concurrency import run_in_threadpool

from pipeline.cmd_bridge.service import CommandBridge


def create_app(
    bridge: CommandBridge,
    *,
    on_startup: Callable[[], None] = lambda: None,
    on_shutdown: Callable[[], None] = lambda: None,
) -> FastAPI:
    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        on_startup()
        try:
            yield
        finally:
            on_shutdown()

    app = FastAPI(
        title="cmd-bridge",
        docs_url=None,
        redoc_url=None,
        openapi_url=None,
        lifespan=lifespan,
    )

    @app.post("/commands")
    async def commands(request: Request) -> JSONResponse:
        body = await request.body()
        # Publish und DB-Abfrage blockieren (PUBACK abwarten): im Thread-Pool.
        response = await run_in_threadpool(
            bridge.handle, request.headers.get("authorization"), body
        )
        return JSONResponse(response.body, status_code=response.status)

    return app
