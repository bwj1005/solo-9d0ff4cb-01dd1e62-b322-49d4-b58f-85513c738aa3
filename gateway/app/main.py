"""FastAPI application: image download gateway with dual-upstream failover."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os

import httpx
from fastapi import FastAPI
from fastapi.responses import JSONResponse, StreamingResponse

from .config import settings
from .manifest import ManifestError, build_manifest
from .models import CreateSessionRequest, DownloadRequest
from .session import SessionRegistry
from .sources import Source
from .stream import stream_image
from .updater import TargetError, run_update

logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
# Per-block upstream traffic is logged by our own stream/fetcher loggers;
# httpx's per-request INFO lines are too verbose for a block-at-a-time gateway.
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)
log = logging.getLogger("gateway")


@contextlib.asynccontextmanager
async def lifespan(app: FastAPI):
    timeout = httpx.Timeout(
        connect=settings.connect_timeout,
        read=settings.read_timeout,
        write=settings.write_timeout,
        pool=settings.pool_timeout,
    )
    app.state.http_client = httpx.AsyncClient(
        timeout=timeout,
        limits=httpx.Limits(max_connections=64, max_keepalive_connections=16),
        follow_redirects=False,
    )
    app.state.sessions = SessionRegistry(max_sessions=settings.session_max)
    app.state.update_lock = asyncio.Lock()
    app.state.sources = tuple(
        Source(name=name, base_url=url)
        for name, url in zip(settings.upstream_names, settings.upstream_urls)
    )
    log.info(
        "gateway started; upstreams=%s read_timeout=%ss block_chunk=%s update_target=%s",
        [(s.name, s.base_url) for s in app.state.sources],
        settings.read_timeout,
        settings.block_chunk_size,
        settings.update_target_path,
    )
    try:
        yield
    finally:
        await app.state.http_client.aclose()


app = FastAPI(
    title="装机镜像下载网关",
    version="1.1.0",
    description=(
        "客户端提交镜像清单（路径/总长度/块大小/各块 SHA-256/起读偏移），"
        "网关从两个 HTTP 上游按 Range 取块，整块验签后才发送范围内字节；"
        "单路断流或错块自动切换另一路，两路同块失败时截断响应并给出续读偏移。"
        "另提供原地更新：POST /v1/update 按同一清单格式在挂载的同尺寸镜像文件上"
        "分块改写（原位正确跳过、盘上复用、缺块回源、环解暂存最多一块）。"
    ),
    lifespan=lifespan,
)


@app.get("/")
async def root() -> dict:
    return {
        "service": "image-download-gateway",
        "version": app.version,
        "endpoints": {
            "download": "POST /v1/download (manifest JSON -> octet-stream)",
            "create_session": "POST /v1/sessions (manifest JSON -> session JSON)",
            "session_status": "GET /v1/sessions/{session_id}",
            "session_stream": "GET /v1/sessions/{session_id}/stream",
            "update": "POST /v1/update (manifest JSON -> in-place update JSON)",
            "health": "GET /healthz",
        },
    }


@app.get("/healthz")
async def healthz() -> dict:
    return {
        "status": "ok",
        "service": "image-download-gateway",
        "upstreams": [
            {"name": s.name, "base_url": s.base_url} for s in app.state.sources
        ],
    }


def _error(status_code: int, code: str, message: str, **extra) -> JSONResponse:
    body = {"error": {"code": code, "message": message, **extra}}
    return JSONResponse(status_code=status_code, content=body)


def _download_headers(session, manifest) -> dict[str, str]:
    # No Content-Length: the response uses chunked framing so that a
    # two-source block failure can end the stream early without a protocol
    # error. The installer compares received bytes against
    # total_size - offset from the original manifest (and can query the
    # session status for the gateway-side resume offset).
    return {
        "X-Session-Id": session.id,
        "X-Block-Size": str(manifest.block_size),
        "X-Total-Size": str(manifest.total_size),
        "X-Start-Offset": str(manifest.offset),
        "X-Expected-Bytes": str(manifest.total_size - manifest.offset),
        "X-Image-Path": manifest.image_path,
        "X-Verified-Blocks": "sha256-per-block",
        "Cache-Control": "no-store",
    }


@app.post("/v1/download")
async def post_download(request: DownloadRequest):
    """Primary contract: submit the manifest, receive raw image bytes.

    On success the body is exactly ``total_size - offset`` bytes of the image.
    If a block cannot be verified from either upstream, the response is
    truncated (short read vs Content-Length); the ``X-Session-Id`` header lets
    the client fetch ``GET /v1/sessions/{id}`` for ``resume_offset``.
    """
    try:
        manifest = build_manifest(request, settings)
    except ManifestError as exc:
        return _error(400, "invalid_manifest", str(exc))

    session = app.state.sessions.create(manifest, manifest.offset)
    log.info(
        "download session=%s image=%s total=%s block=%s offset=%s blocks=%d",
        session.id,
        manifest.image_path,
        manifest.total_size,
        manifest.block_size,
        manifest.offset,
        manifest.n_blocks,
    )

    return StreamingResponse(
        stream_image(
            app.state.http_client,
            app.state.sources,
            session,
            manifest,
            settings,
        ),
        media_type="application/octet-stream",
        headers=_download_headers(session, manifest),
    )


@app.post("/v1/sessions", status_code=201)
async def create_session(request: CreateSessionRequest):
    """Create a resumable download session without streaming bytes yet."""
    try:
        manifest = build_manifest(request, settings)
    except ManifestError as exc:
        return _error(400, "invalid_manifest", str(exc))
    session = app.state.sessions.create(manifest, manifest.offset)
    return JSONResponse(status_code=201, content=session.to_dict())


@app.get("/v1/sessions/{session_id}")
async def get_session(session_id: str):
    session = app.state.sessions.get(session_id)
    if session is None:
        return _error(404, "session_not_found", f"unknown session {session_id}")
    return session.to_dict()


@app.get("/v1/sessions/{session_id}/stream")
async def stream_session(session_id: str):
    """Stream bytes for a previously created session."""
    session = app.state.sessions.get(session_id)
    if session is None:
        return _error(404, "session_not_found", f"unknown session {session_id}")
    manifest = session.manifest
    return StreamingResponse(
        stream_image(
            app.state.http_client,
            app.state.sources,
            session,
            manifest,
            settings,
        ),
        media_type="application/octet-stream",
        headers=_download_headers(session, manifest),
    )


@app.post("/v1/update")
async def post_update(request: DownloadRequest):
    """Rewrite the mounted target file in place to match the manifest.

    Same manifest format as ``POST /v1/download`` (``offset`` is accepted for
    compatibility and ignored). The target is the server-configured
    ``UPDATE_TARGET_PATH`` -- a mounted, same-size image file standing in for
    the install disk. Blocks already correct are skipped; content found
    elsewhere on the disk is reused locally; only missing content is fetched
    from the dual upstreams. Overwrite cycles are broken with at most one
    in-memory stash block (or an upstream re-fetch while the stash is held).

    Returns ``200`` with ``status=completed`` when every block matches the
    manifest afterwards, or ``409`` with ``status=incomplete`` naming
    ``failed_block`` when both upstreams failed a needed block; blocks already
    written are kept and re-POSTing the same manifest resumes from the
    on-disk state.
    """
    try:
        manifest = build_manifest(request, settings)
    except ManifestError as exc:
        return _error(400, "invalid_manifest", str(exc))
    if manifest.n_blocks > settings.update_max_blocks:
        return _error(
            400,
            "invalid_manifest",
            f"manifest describes {manifest.n_blocks} blocks, above the in-place "
            f"update limit UPDATE_MAX_BLOCKS={settings.update_max_blocks}",
        )

    lock = app.state.update_lock
    if lock.locked():
        return _error(
            409, "update_in_progress", "another in-place update is currently running"
        )
    async with lock:
        try:
            result = await run_update(
                app.state.http_client,
                app.state.sources,
                manifest,
                settings,
                settings.update_target_path,
            )
        except TargetError as exc:
            return _error(409, exc.code, exc.message)
        except OSError as exc:
            return _error(500, "io_error", f"target file I/O failed: {exc}")

    body = result.to_dict()
    if result.status == "completed":
        return JSONResponse(status_code=200, content=body)
    return JSONResponse(status_code=409, content=body)
