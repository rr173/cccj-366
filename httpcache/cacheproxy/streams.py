"""Byte streaming for cache hits and in-flight fetch followers.

Three sources, one contract: every reader receives the representation from
byte zero at its own pace, and any truncation relative to the validated
length raises :class:`FetchAborted` rather than silently delivering a short
body.

* ``stream_blob``       - an immutable, already validated blob file.
* ``stream_local_spool``- a fetch owned by this process; reads the growing
                          spool and wakes on the fetch's condition variable.
* ``stream_remote_spool``- a fetch owned by another process; polls spool
                          size and follows the rename into the blob dir.
"""
from __future__ import annotations

import asyncio
import contextlib
from typing import AsyncIterator

from .coordinator import (
    FetchAborted,
    Handle,
    LocalFetch,
    RemoteFollower,
    Subscriber,
)
from .storage import Storage

READ_CHUNK = 64 * 1024


async def stream_blob(
    storage: Storage, blob_id: str, expected_size: int
) -> AsyncIterator[bytes]:
    """Stream a published blob while holding a reader ref the whole time."""
    ref = storage.acquire_blob_ref(blob_id)
    delivered = 0
    try:
        path = storage.blob_path(blob_id)
        fh = await asyncio.to_thread(open, path, "rb")
        try:
            while delivered < expected_size:
                chunk = await asyncio.to_thread(
                    fh.read, min(READ_CHUNK, expected_size - delivered)
                )
                if not chunk:
                    raise FetchAborted(
                        "blob truncated: expected "
                        f"{expected_size}, got {delivered}"
                    )
                delivered += len(chunk)
                yield chunk
        finally:
            await asyncio.to_thread(fh.close)
    finally:
        storage.release_blob_ref(ref)
    if delivered != expected_size:  # pragma: no cover - guarded above
        raise FetchAborted("blob length mismatch")


async def stream_local_spool(
    local: LocalFetch, sub: Subscriber
) -> AsyncIterator[bytes]:
    """Follow an in-process fetch from byte zero, even when joining late."""
    expected = local.meta.content_length
    if expected is None:
        raise FetchAborted("origin response lacks Content-Length")
    # A very late joiner may arrive after the validated spool was renamed
    # into the immutable blob directory: serve the blob from byte zero.
    if local.completed and local.blob_id:
        pub = local.published_entry
        size = pub.size if pub is not None and pub.size else expected
        async for chunk in stream_blob(local.storage, local.blob_id, size):
            yield chunk
        return

    opened_blob = False
    # The spool is created lazily by the fetch's first chunk write, which can
    # race with a very eager first reader. While the fetch is still in
    # flight, a missing file is transient: retry briefly instead of failing.
    deadline = asyncio.get_running_loop().time() + 10.0
    while True:
        try:
            fh = await asyncio.to_thread(open, local.body_path, "rb")
            break
        except FileNotFoundError:
            if local.blob_id:
                # Rename/hardlink publication repointed us at the blob.
                pub = local.published_entry
                size = pub.size if pub is not None and pub.size else expected
                async for chunk in stream_blob(
                    local.storage, local.blob_id, size
                ):
                    yield chunk
                return
            if local.failed:
                raise local.failure or FetchAborted("origin fetch failed")
            if local.completed or asyncio.get_running_loop().time() > deadline:
                raise FetchAborted("fetch body never appeared on disk")
            await asyncio.sleep(0.01)

    delivered = 0
    try:
        while delivered < expected:
            size = await local.wait_size(sub)
            if local.failed:
                raise local.failure or FetchAborted("origin fetch failed")
            if local.detached:
                raise FetchAborted("cache entry purged during transfer")

            # The fetch may complete and rename the spool while we waited.
            if local.completed and local.blob_id and not opened_blob:
                await asyncio.to_thread(fh.close)
                fh = await asyncio.to_thread(
                    open, local.storage.blob_path(local.blob_id), "rb"
                )
                opened_blob = True
                size = expected

            if size > delivered:
                await asyncio.to_thread(fh.seek, delivered)
                chunk = await asyncio.to_thread(fh.read, size - delivered)
                if not chunk:
                    if local.blob_id and not opened_blob:
                        await asyncio.to_thread(fh.close)
                        fh = await asyncio.to_thread(
                            open,
                            local.storage.blob_path(local.blob_id),
                            "rb",
                        )
                        opened_blob = True
                        continue
                    raise FetchAborted("spool read returned no data")
                delivered += len(chunk)
                sub.offset = delivered
                sub.last_progress = asyncio.get_running_loop().time()
                yield chunk
            elif local.completed:
                if local.blob_id:
                    async for piece in _drain_blob_tail(
                        local.storage, local.blob_id, delivered, expected
                    ):
                        delivered += len(piece)
                        yield piece
                    break
                raise FetchAborted(
                    "fetch completed but spool ended before Content-Length"
                )
    finally:
        await asyncio.to_thread(fh.close)
    if delivered != expected:
        raise FetchAborted(
            f"transfer truncated: expected {expected}, got {delivered}"
        )


async def _drain_blob_tail(
    storage: Storage, blob_id: str, skip: int, expected: int
) -> AsyncIterator[bytes]:
    ref = storage.acquire_blob_ref(blob_id)
    try:
        fh = await asyncio.to_thread(open, storage.blob_path(blob_id), "rb")
        try:
            await asyncio.to_thread(fh.seek, skip)
            remaining = expected - skip
            while remaining > 0:
                chunk = await asyncio.to_thread(
                    fh.read, min(READ_CHUNK, remaining)
                )
                if not chunk:
                    raise FetchAborted("blob tail truncated")
                remaining -= len(chunk)
                yield chunk
        finally:
            await asyncio.to_thread(fh.close)
    finally:
        storage.release_blob_ref(ref)


async def stream_remote_spool(
    follower: RemoteFollower,
) -> AsyncIterator[bytes]:
    """Follow another process's fetch from byte zero."""
    expected = follower.meta.content_length
    if expected is None:
        raise FetchAborted("origin response lacks Content-Length")
    fh = await follower.open_spool()
    delivered = 0
    moved_to_blob = False
    try:
        while delivered < expected:
            signal = await follower.wait_size(delivered)
            if signal == -3:
                raise FetchAborted(
                    "remote fetch answered 304; no body to stream"
                )
            if signal == -2:
                # Spool was renamed into the immutable blob. Reopen once.
                await asyncio.to_thread(fh.close)
                fh = await asyncio.to_thread(
                    open,
                    follower.storage.blob_path(follower.blob_id),
                    "rb",
                )
                await asyncio.to_thread(fh.seek, delivered)
                moved_to_blob = True
                size = expected
            else:
                size = signal
            if size > delivered:
                await asyncio.to_thread(fh.seek, delivered)
                chunk = await asyncio.to_thread(fh.read, size - delivered)
                if not chunk:
                    raise FetchAborted("remote spool read returned no data")
                delivered += len(chunk)
                yield chunk
            if moved_to_blob:
                # Read the remainder straight out of the immutable blob.
                async for piece in _drain_blob_tail(
                    follower.storage,
                    follower.blob_id,
                    delivered,
                    expected,
                ):
                    delivered += len(piece)
                    yield piece
                break
    finally:
        with contextlib.suppress(Exception):
            await asyncio.to_thread(fh.close)
    if delivered != expected:
        raise FetchAborted(
            f"remote transfer truncated: expected {expected}, "
            f"got {delivered}"
        )


def stream_handle(handle: Handle) -> AsyncIterator[bytes]:
    """Pick the right streaming source for a coordinator handle."""
    if handle.kind == "local":
        assert isinstance(handle.fetch, LocalFetch)
        assert handle.subscriber is not None
        return stream_local_spool(handle.fetch, handle.subscriber)
    assert isinstance(handle.fetch, RemoteFollower)
    return stream_remote_spool(handle.fetch)
