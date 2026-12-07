"""In-place block-level image update on a mounted same-size target file.

The install disk cannot hold a second image copy, so instead of downloading
the new image next to the old one, the gateway rewrites the *existing* image
file block by block:

* blocks already matching the target manifest are skipped in place;
* a block whose target content currently sits at another position of the same
  file is copied from there (chunked read/write, digest verified against the
  manifest *before* anything is written);
* only content that exists nowhere on the disk is fetched from the dual
  upstreams (same verified failover path as the download API) -- this is
  also the fallback when a retry finds content gone from the disk (e.g.
  after a crash between stashing and rewriting a block);
* when several blocks mutually occupy each other's target position (an
  overwrite cycle), exactly one block is stashed in memory to break the
  cycle. One stash always suffices: the read-dependency graph has
  out-degree <= 1, so each of its weak components holds at most one cycle,
  and stashing a cycle node lets its whole component resolve in a single
  wave -- the stash is therefore always free again before the next stall;
* if both upstreams fail to supply a needed block the update stops, reports
  the failed block and keeps everything written so far; re-submitting the
  same manifest resumes from the on-disk state, because the fresh scan skips
  every block that is already correct.

Memory bound: one working block (upstream fetch buffer, same as the download
path) plus at most one stashed block; disk-to-disk copies stream in
``UPDATE_IO_CHUNK_SIZE`` chunks and never materialize a second block.
"""

from __future__ import annotations

import asyncio
import hashlib
import heapq
import logging
import os
import time
from dataclasses import dataclass, field
from typing import Any

import httpx

from .config import Settings
from .fetcher import BlockUnavailable, fetch_verified_block
from .manifest import Manifest
from .sources import Source

log = logging.getLogger("gateway.updater")

ACTION_DISK = "disk"
ACTION_STASH = "stash"
ACTION_UPSTREAM = "upstream"


class TargetError(Exception):
    """The mounted target file cannot be updated as requested."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


@dataclass
class _Stash:
    """The single in-memory block buffer used to break an overwrite cycle."""

    data: bytes
    digest: str
    origin: int
    users: set[int]


@dataclass
class UpdateResult:
    manifest: Manifest
    target_path: str
    status: str = "completed"
    #: block index -> "disk:<j>" | "stash:<origin>" | "upstream:<name>"
    #: (blocks not listed were already correct in place)
    block_actions: dict[int, str] = field(default_factory=dict)
    already_ok: int = 0
    disk_copied: int = 0
    stash_written: int = 0
    upstream_fetched: int = 0
    stash_ops: int = 0
    stash_peak_blocks: int = 0
    blocks_written: int = 0
    bytes_written: int = 0
    elapsed_ms: int = 0
    failed_block: int | None = None
    error: dict[str, Any] | None = None

    def to_dict(self) -> dict[str, Any]:
        m = self.manifest
        return {
            "status": self.status,
            "target_path": self.target_path,
            "image_path": m.image_path,
            "total_size": m.total_size,
            "block_size": m.block_size,
            "blocks": m.n_blocks,
            "summary": {
                "already_ok": self.already_ok,
                "disk_copied": self.disk_copied,
                "stash_written": self.stash_written,
                "disk_reused": self.disk_copied + self.stash_written,
                "upstream_fetched": self.upstream_fetched,
                "stash_ops": self.stash_ops,
                "stash_peak_blocks": self.stash_peak_blocks,
                "blocks_written": self.blocks_written,
                "bytes_written": self.bytes_written,
                "elapsed_ms": self.elapsed_ms,
            },
            "block_actions": {str(k): v for k, v in sorted(self.block_actions.items())},
            "failed_block": self.failed_block,
            "error": self.error,
        }


def check_target_geometry(target_path: str, manifest: Manifest) -> None:
    """The target must be an existing regular file of exactly total_size bytes."""
    try:
        st = os.stat(target_path)
    except FileNotFoundError:
        raise TargetError(
            "target_not_found",
            f"target file {target_path} does not exist; in-place update needs a "
            f"mounted same-size image file of {manifest.total_size} bytes",
        ) from None
    except OSError as exc:
        raise TargetError(
            "target_unavailable", f"cannot stat target file {target_path}: {exc}"
        ) from exc
    if not os.path.isfile(target_path):
        raise TargetError(
            "target_not_regular", f"target {target_path} is not a regular file"
        )
    if st.st_size != manifest.total_size:
        raise TargetError(
            "target_size_mismatch",
            f"target file {target_path} is {st.st_size} bytes but the manifest "
            f"describes {manifest.total_size} bytes; in-place update requires a "
            "same-size image file",
        )


def scan_target(target_path: str, manifest: Manifest, chunk_size: int) -> list[str]:
    """SHA-256 of every current on-disk block (sequential chunked reads)."""
    hashes: list[str] = []
    with open(target_path, "rb") as f:
        for index in range(manifest.n_blocks):
            remaining = manifest.block_length(index)
            digest = hashlib.sha256()
            while remaining > 0:
                data = f.read(min(chunk_size, remaining))
                if not data:
                    break  # truncated externally; the digest simply won't match
                digest.update(data)
                remaining -= len(data)
            hashes.append(digest.hexdigest())
    return hashes


def plan_update(
    manifest: Manifest, current: list[str]
) -> tuple[list[bool], list[tuple[str, int | None]]]:
    """Decide where every non-OK block's target content comes from.

    Returns ``(done, sources)``. ``sources[i]`` is ``("disk", j)`` when the
    content already sits on the disk at block ``j`` -- a block that is already
    finished is preferred because it is never overwritten and therefore adds
    no ordering constraint -- or ``("upstream", None)`` when the content
    exists nowhere on the disk.
    """
    n = manifest.n_blocks
    target = manifest.sha256_blocks
    done = [current[i] == target[i] for i in range(n)]

    positions: dict[str, list[int]] = {}
    for index, digest in enumerate(current):
        positions.setdefault(digest, []).append(index)

    sources: list[tuple[str, int | None]] = [(ACTION_UPSTREAM, None)] * n
    for i in range(n):
        if done[i]:
            continue
        # ``i`` itself is never a candidate: not done means current[i] != target[i].
        candidates = positions.get(target[i], [])
        chosen = next((j for j in candidates if done[j]), None)
        if chosen is None and candidates:
            chosen = candidates[0]
        if chosen is not None:
            sources[i] = (ACTION_DISK, chosen)
    return done, sources


def _find_cycle_node(unprocessed: set[int], src: list[list[Any]]) -> int:
    """Return an unprocessed block index that sits on an overwrite cycle.

    Called only when the ready queue is empty while blocks remain, which
    means every unprocessed block is still read by at least one other
    unprocessed block -- a finite digraph where every node has an incoming
    edge always contains a directed cycle, and any walk that enters the
    cycle revisits a node of the same walk.
    """
    globally_seen: set[int] = set()
    for root in sorted(unprocessed):
        if root in globally_seen:
            continue
        pos: dict[int, int] = {}
        u = root
        while True:
            if u in pos:
                return u  # revisited within this walk -> u is on a cycle
            if u in globally_seen:
                break
            pos[u] = len(pos)
            kind, nxt = src[u]
            if kind != ACTION_DISK or nxt not in unprocessed:
                break
            u = nxt
        globally_seen.update(pos)
    raise RuntimeError("update planner bug: stall without an overwrite cycle")


def _hash_block_fd(fd: int, manifest: Manifest, index: int, chunk_size: int) -> str:
    digest = hashlib.sha256()
    offset = manifest.block_start(index)
    remaining = manifest.block_length(index)
    while remaining > 0:
        data = os.pread(fd, min(chunk_size, remaining), offset)
        if not data:
            break
        digest.update(data)
        offset += len(data)
        remaining -= len(data)
    return digest.hexdigest()


def _pwrite_all(fd: int, data: bytes | memoryview, offset: int) -> None:
    view = memoryview(data)
    while view:
        written = os.pwrite(fd, view, offset)
        offset += written
        view = view[written:]


def _copy_block_fd(
    fd: int, manifest: Manifest, source: int, dest: int, chunk_size: int
) -> None:
    """Copy block ``source`` onto block ``dest`` in chunks (same file)."""
    read_off = manifest.block_start(source)
    write_off = manifest.block_start(dest)
    remaining = manifest.block_length(dest)
    while remaining > 0:
        data = os.pread(fd, min(chunk_size, remaining), read_off)
        if not data:
            raise TargetError(
                "target_changed",
                f"short read at block {source} while copying to block {dest}",
            )
        _pwrite_all(fd, data, write_off)
        read_off += len(data)
        write_off += len(data)
        remaining -= len(data)


def _write_block_fd(
    fd: int, manifest: Manifest, index: int, data: bytes, chunk_size: int
) -> None:
    offset = manifest.block_start(index)
    view = memoryview(data)
    while view:
        chunk = view[:chunk_size]
        _pwrite_all(fd, chunk, offset)
        offset += len(chunk)
        view = view[len(chunk):]


async def run_update(
    client: httpx.AsyncClient,
    sources: tuple[Source, ...],
    manifest: Manifest,
    settings: Settings,
    target_path: str,
) -> UpdateResult:
    """Rewrite ``target_path`` in place so every block matches ``manifest``.

    Never raises for upstream failures: an unrecoverable block yields an
    ``incomplete`` result naming the block; everything written so far stays.
    """
    check_target_geometry(target_path, manifest)

    started = time.monotonic()
    io_chunk = settings.update_io_chunk_size
    n = manifest.n_blocks
    target = manifest.sha256_blocks

    # Phase 1: hash the whole target file (in a thread: for a large image
    # this is the one long-running CPU/IO pass).
    current = await asyncio.to_thread(scan_target, target_path, manifest, io_chunk)
    done, planned = plan_update(manifest, current)

    result = UpdateResult(manifest=manifest, target_path=target_path)
    result.already_ok = sum(done)
    log.info(
        "update start: target=%s blocks=%d already_ok=%d to_write=%d",
        target_path,
        n,
        result.already_ok,
        n - result.already_ok,
    )

    processed = list(done)
    remaining = n - result.already_ok

    # Ordering constraint: block i must be written before the block it reads
    # from is overwritten. waiters[j] counts not-yet-written blocks that still
    # need to read position j; j may be overwritten only when it reaches zero.
    waiters = [0] * n
    for i in range(n):
        if not done[i] and planned[i][0] == ACTION_DISK:
            j = planned[i][1]
            if not done[j]:  # type: ignore[index]
                waiters[j] += 1

    src: list[list[Any]] = [[kind, arg] for kind, arg in planned]
    stash: _Stash | None = None
    ready = [i for i in range(n) if not processed[i] and waiters[i] == 0]
    heapq.heapify(ready)
    unprocessed: set[int] = {i for i in range(n) if not processed[i]}

    fd = os.open(target_path, os.O_RDWR)
    try:
        while remaining > 0:
            if not ready:
                # Everything left sits on overwrite cycles. Break one cycle
                # by stashing a single block of it in memory: its readers
                # then read the stash and its position becomes freely
                # writable. One stash always suffices (see module docstring),
                # so a held stash at this point means a planner bug.
                if stash is not None:
                    raise RuntimeError(
                        "update planner bug: stash still in use at a stall"
                    )
                victim = _find_cycle_node(unprocessed, src)
                data = os.pread(
                    fd, manifest.block_length(victim), manifest.block_start(victim)
                )
                digest = hashlib.sha256(data).hexdigest()
                if digest != current[victim]:
                    raise TargetError(
                        "target_changed",
                        f"block {victim} changed on disk during the update",
                    )
                stash = _Stash(data=data, digest=digest, origin=victim, users=set())
                result.stash_ops += 1
                result.stash_peak_blocks = max(result.stash_peak_blocks, 1)
                for i in unprocessed:
                    if src[i][0] == ACTION_DISK and src[i][1] == victim:
                        src[i] = [ACTION_STASH, None]
                        stash.users.add(i)
                        waiters[victim] -= 1
                heapq.heappush(ready, victim)
                log.info(
                    "update: stashed block %d in memory to break an overwrite cycle",
                    victim,
                )
                continue

            i = heapq.heappop(ready)
            kind, arg = src[i]

            if kind == ACTION_DISK:
                j = arg
                # Verify the on-disk source against the target digest BEFORE
                # writing anything to position i.
                source_hash = await asyncio.to_thread(
                    _hash_block_fd, fd, manifest, j, io_chunk
                )
                if source_hash == target[i]:
                    await asyncio.to_thread(_copy_block_fd, fd, manifest, j, i, io_chunk)
                    result.disk_copied += 1
                    result.block_actions[i] = f"disk:{j}"
                    log.debug("update: block %d copied from on-disk block %d", i, j)
                else:
                    # The disk changed under us; fall back to the upstreams.
                    log.warning(
                        "update: on-disk source block %d no longer matches the "
                        "target of block %d; fetching from upstream",
                        j,
                        i,
                    )
                    kind = ACTION_UPSTREAM

            if kind == ACTION_STASH:
                assert stash is not None and i in stash.users
                if stash.digest != target[i] or hashlib.sha256(stash.data).hexdigest() != target[i]:
                    raise RuntimeError("update planner bug: stash content mismatch")
                await asyncio.to_thread(
                    _write_block_fd, fd, manifest, i, stash.data, io_chunk
                )
                stash.users.discard(i)
                result.stash_written += 1
                result.block_actions[i] = f"stash:{stash.origin}"
                log.debug(
                    "update: block %d written from stashed block %d", i, stash.origin
                )
                if not stash.users:
                    stash = None  # release the one-block buffer

            if kind == ACTION_UPSTREAM:
                try:
                    data, source_name, _ms = await fetch_verified_block(
                        client, sources, manifest, i, settings
                    )
                except BlockUnavailable as failure:
                    result.status = "incomplete"
                    result.failed_block = i
                    result.error = {
                        "code": "block_unavailable",
                        "message": str(failure),
                        "block": i,
                        "failures": failure.failures,
                        "resume": (
                            "fix the upstreams and POST the same manifest again; "
                            "blocks already written are kept and skipped"
                        ),
                    }
                    log.warning(
                        "update: block %d unavailable from both upstreams; "
                        "stopping with %d block(s) written",
                        i,
                        result.blocks_written,
                    )
                    break
                await asyncio.to_thread(_write_block_fd, fd, manifest, i, data, io_chunk)
                result.upstream_fetched += 1
                result.block_actions[i] = f"upstream:{source_name}"
                log.debug("update: block %d fetched from upstream %s", i, source_name)
                del data

            processed[i] = True
            unprocessed.discard(i)
            remaining -= 1
            result.blocks_written += 1
            result.bytes_written += manifest.block_length(i)

            # Release the ordering edge this block held on its planned source.
            planned_kind, planned_arg = src[i]
            if planned_kind == ACTION_DISK and not done[planned_arg]:
                waiters[planned_arg] -= 1
                if waiters[planned_arg] == 0 and not processed[planned_arg]:
                    heapq.heappush(ready, planned_arg)

            await asyncio.sleep(0)  # let downloads/health checks interleave

        if result.blocks_written:
            os.fsync(fd)  # keep already-written blocks durable, even on abort
    finally:
        os.close(fd)

    result.elapsed_ms = int((time.monotonic() - started) * 1000)
    log.info(
        "update %s: target=%s written=%d (disk=%d stash=%d upstream=%d) "
        "already_ok=%d stash_ops=%d failed_block=%s elapsed=%dms",
        result.status,
        target_path,
        result.blocks_written,
        result.disk_copied,
        result.stash_written,
        result.upstream_fetched,
        result.already_ok,
        result.stash_ops,
        result.failed_block,
        result.elapsed_ms,
    )
    return result
