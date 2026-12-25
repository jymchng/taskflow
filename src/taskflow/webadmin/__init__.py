"""FastAPI admin service for the taskflow web console.

The app factory wires an :class:`~taskflow.webadmin.service.WebAdminService`
(a real taskflow Scheduler on SQLite) to the JSON API under ``/api`` and, when
``web/dist`` exists, serves the built single-page console from the same
process::

    from taskflow.webadmin import create_app

    app = create_app()                 # uvicorn app:app
    # python -m taskflow.webadmin      # equivalent, reads env config

The web stack is an optional extra: ``pip install "aiotaskflow[web]"``.
"""

from __future__ import annotations

import logging
import os
import stat
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.middleware.gzip import GZipMiddleware
from starlette.responses import Response
from starlette.types import Scope

from taskflow import __version__
from taskflow.exceptions import (
    DeserializationError,
    PayloadTooLargeError,
    ScheduleNotFoundError,
    SerializationError,
    TaskNotFoundError,
)
from taskflow.scheduler.scheduler import Scheduler
from taskflow.webadmin.auth import TokenForChanges, document_api_token
from taskflow.webadmin.errors import ApiError, error_payload
from taskflow.webadmin.hosts import AllowedHosts
from taskflow.webadmin.routes import router
from taskflow.webadmin.service import WebAdminService
from taskflow.webadmin.settings import Settings

__all__ = ["create_app"]

logger = logging.getLogger("taskflow.webadmin")

# Stable error codes for HTTP errors raised by the framework (routing, methods,
# ...) so every non-2xx JSON response uses the documented envelope.
_HTTP_ERROR_CODES = {
    400: "bad_request",
    401: "unauthorized",
    403: "forbidden",
    404: "not_found",
    405: "method_not_allowed",
    409: "conflict",
    413: "payload_too_large",
    422: "validation_error",
    429: "rate_limited",
}

# The SPA shell must be revalidated on every load so a deploy is picked up
# immediately; the ETag still turns an unchanged shell into a 304.
_NO_CACHE = "no-cache"
# Vite emits content-hashed names under /assets, so a URL's bytes never change:
# cache it for a year and skip revalidation entirely.
_IMMUTABLE = "public, max-age=31536000, immutable"


class _ImmutableAssets(StaticFiles):
    """StaticFiles for content-hashed assets, cached immutably by browsers."""

    def file_response(
        self,
        full_path: os.PathLike[str] | str,
        stat_result: os.stat_result,
        scope: Scope,
        status_code: int = 200,
    ) -> Response:
        response = super().file_response(full_path, stat_result, scope, status_code)
        response.headers["Cache-Control"] = _IMMUTABLE
        return response


def _error_response(
    status_code: int,
    code: str,
    message: str,
    hint: str | None = None,
) -> JSONResponse:
    return JSONResponse(status_code=status_code, content=error_payload(code, message, hint))


def _install_error_handlers(app: FastAPI) -> None:
    @app.exception_handler(ApiError)
    async def _handle_api_error(request: Request, exc: ApiError) -> JSONResponse:
        return _error_response(exc.status_code, exc.code, exc.message, exc.hint)

    @app.exception_handler(RequestValidationError)
    async def _handle_validation_error(
        request: Request, exc: RequestValidationError
    ) -> JSONResponse:
        details: list[str] = []
        for error in exc.errors():
            location = ".".join(
                str(part) for part in error.get("loc", ()) if part not in ("body", "query")
            )
            message = str(error.get("msg", "invalid value"))
            details.append(f"{location}: {message}" if location else message)
        return _error_response(
            422,
            "validation_error",
            "Request validation failed",
            "; ".join(details) or None,
        )

    @app.exception_handler(PayloadTooLargeError)
    async def _handle_payload_too_large(
        request: Request, exc: PayloadTooLargeError
    ) -> JSONResponse:
        return _error_response(
            422,
            "payload_too_large",
            str(exc),
            "send less data, or a reference to it, or raise payload_max_bytes on the scheduler",
        )

    @app.exception_handler(SerializationError)
    async def _handle_unserializable(request: Request, exc: SerializationError) -> JSONResponse:
        if isinstance(exc, DeserializationError):  # stored data, not the request
            return await _handle_unexpected(request, exc)
        return _error_response(422, "validation_error", str(exc))

    @app.exception_handler(ScheduleNotFoundError)
    async def _handle_schedule_not_found(
        request: Request, exc: ScheduleNotFoundError
    ) -> JSONResponse:
        return _error_response(404, "schedule_not_found", str(exc))

    @app.exception_handler(TaskNotFoundError)
    async def _handle_task_not_found(request: Request, exc: TaskNotFoundError) -> JSONResponse:
        return _error_response(404, "task_not_found", str(exc))

    @app.exception_handler(StarletteHTTPException)
    async def _handle_http_error(request: Request, exc: StarletteHTTPException) -> JSONResponse:
        message = exc.detail if isinstance(exc.detail, str) else "HTTP error"
        code = _HTTP_ERROR_CODES.get(exc.status_code, "http_error")
        return _error_response(exc.status_code, code, message)

    @app.exception_handler(Exception)
    async def _handle_unexpected(request: Request, exc: Exception) -> JSONResponse:
        logger.exception("unhandled error while serving %s", request.url.path, exc_info=exc)
        return _error_response(500, "internal_error", "Internal server error")


def _file_response(path: Path, request: Request, cache_control: str | None = None) -> Response:
    """Serve a built file with a cache policy and cheap ETag revalidation."""
    headers = {"Cache-Control": cache_control} if cache_control else None
    response = FileResponse(path, stat_result=path.stat(), headers=headers)
    etag = response.headers.get("etag")
    if_none_match = request.headers.get("if-none-match")
    if etag and if_none_match:
        tags = {tag.strip().removeprefix("W/") for tag in if_none_match.split(",")}
        if "*" in tags or etag in tags:
            not_modified = {"ETag": etag}
            if cache_control:
                not_modified["Cache-Control"] = cache_control
            return Response(status_code=304, headers=not_modified)
    return response


def _install_spa(app: FastAPI, dist_dir: Path | None) -> None:
    """Serve the built SPA (StaticFiles for assets + index.html fallback)."""
    dist = dist_dir
    if dist is not None:
        assets = dist / "assets"
        if assets.is_dir():
            app.mount("/assets", _ImmutableAssets(directory=assets), name="assets")

    @app.get("/{full_path:path}", include_in_schema=False)
    async def spa_fallback(full_path: str, request: Request) -> Response:
        if full_path == "api" or full_path.startswith("api/"):
            return _error_response(
                404,
                "not_found",
                f"no API route for /{full_path}",
                "See /api/docs for the available routes",
            )
        if dist is not None:
            root = dist.resolve()
            if full_path:
                try:
                    candidate = (dist / full_path).resolve()
                    # Not is_file(): since Python 3.14 it hides the errors below.
                    is_file = stat.S_ISREG(candidate.stat().st_mode)
                except (FileNotFoundError, NotADirectoryError):
                    is_file = False
                except (OSError, ValueError):  # too long, or a null byte
                    return _error_response(404, "not_found", "no such page")
                if is_file and root in candidate.parents:
                    cache_control = _NO_CACHE if candidate.name == "index.html" else None
                    return _file_response(candidate, request, cache_control)
            index = dist / "index.html"
            if index.is_file():
                return _file_response(index, request, _NO_CACHE)
        return _error_response(
            404,
            "not_found",
            f"no route for /{full_path}",
            "Build the web console into web/dist or set TASKFLOW_WEBADMIN_WEB_DIST",
        )


def create_app(
    settings: Settings | None = None,
    *,
    tasks: Sequence[Any] = (),
    scheduler: Scheduler | None = None,
    service: WebAdminService | None = None,
) -> FastAPI:
    """Build the console application.

    ``tasks`` are registered on the scheduler (decorated task callables,
    e.g. ``@task(name="...")``). When no tasks are given the bundled ``ping``
    demo task is registered. Inject ``scheduler`` or ``service`` to embed the
    console in an existing runtime; the app then owns its start/stop lifecycle
    for the duration of its own lifespan.
    """
    settings = settings or Settings.from_env()
    admin_service = service or WebAdminService(settings, scheduler=scheduler, tasks=tasks)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        await admin_service.start()
        try:
            yield
        finally:
            await admin_service.stop()

    app = FastAPI(
        title=settings.title,
        version=__version__,
        lifespan=lifespan,
        docs_url="/api/docs",
        redoc_url=None,
        openapi_url="/api/openapi.json",
    )
    app.state.service = admin_service
    app.state.settings = settings

    # Added first, so that it runs inside CORS and a console on another origin can
    # read the refusal.
    app.add_middleware(TokenForChanges)
    any_host = "*" in settings.allowed_hosts or (
        settings.api_token is not None and not settings.allowed_hosts
    )
    if not any_host:
        app.add_middleware(AllowedHosts, names=settings.allowed_hosts)

    if settings.cors_origins:
        app.add_middleware(
            CORSMiddleware,
            allow_origins=list(settings.cors_origins),
            allow_methods=["*"],
            allow_headers=["*"],
        )

    # Compress JSON and text assets on the wire; tiny responses stay as-is.
    app.add_middleware(GZipMiddleware, minimum_size=1024)

    app.include_router(router)
    _install_error_handlers(app)
    _install_spa(app, settings.web_dist_dir)
    document_api_token(app)
    return app
