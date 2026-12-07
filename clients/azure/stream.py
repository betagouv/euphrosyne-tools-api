"""
Streaming zip files from Azure file shares.

This module provides functions for streaming and zipping files from Azure file shares.
"""

import asyncio
import datetime
import logging
import os
from collections import deque
from collections.abc import AsyncGenerator, Coroutine, Generator
from stat import S_IFREG
from typing import Any

from azure.storage.fileshare._download import StorageStreamDownloader
from stream_zip import ZIP_AUTO, Method, async_stream_zip  # type: ignore[attr-defined]

logger = logging.getLogger(__name__)

StreamZipFile = tuple[str, datetime.datetime, int, Method, AsyncGenerator[bytes, None]]

# Size of the segments a run file downloader keeps in memory: the first
# download call (`max_single_get_size`) and each following chunk
# (`max_chunk_get_size`). Azure SDK default for the first call is 32 MiB.
RUN_DATA_DOWNLOAD_SEGMENT_SIZE = 4 * 1024 * 1024

# Number of downloaders opened ahead of the file being zipped.
DEFAULT_PREFETCH_FILES = 4
MAX_PREFETCH_FILES = 8

# Number of run data zip streams served at the same time by the process.
DEFAULT_MAX_CONCURRENT_ZIP_STREAMS = 5


def get_prefetch_files_limit() -> int:
    """Number of run files downloaded ahead of the one being zipped, read from
    FILESHARE_DOWNLOAD_CONCURRENT_FILES_LIMIT and capped to MAX_PREFETCH_FILES."""
    return _get_positive_int_env(
        "FILESHARE_DOWNLOAD_CONCURRENT_FILES_LIMIT",
        default=DEFAULT_PREFETCH_FILES,
        maximum=MAX_PREFETCH_FILES,
    )


def _get_positive_int_env(name: str, default: int, maximum: int | None = None) -> int:
    value = default
    try:
        value = int(os.environ[name])
    except KeyError:
        pass
    except ValueError as error:
        logger.error(error)
    if value < 1:
        value = default
    if maximum is not None:
        value = min(value, maximum)
    return value


class ZipStreamSlot:
    """A slot taken in a `ZipStreamLimiter`. `release` can be called several
    times; only the first call frees the slot."""

    def __init__(self, limiter: "ZipStreamLimiter"):
        self._limiter = limiter
        self._released = False

    def release(self):
        if not self._released:
            self._released = True
            self._limiter._active -= 1  # pylint: disable=protected-access


class ZipStreamLimiter:
    """Caps the number of zip streams served at the same time. Used from the
    event loop only, so no lock is needed."""

    def __init__(self, limit: int | None = None):
        self._limit = limit
        self._active = 0

    @property
    def limit(self) -> int:
        if self._limit is not None:
            return self._limit
        return _get_positive_int_env(
            "RUN_DATA_ZIP_MAX_CONCURRENT_STREAMS",
            default=DEFAULT_MAX_CONCURRENT_ZIP_STREAMS,
        )

    @property
    def active(self) -> int:
        return self._active

    def try_acquire(self) -> ZipStreamSlot | None:
        if self._active >= self.limit:
            return None
        self._active += 1
        return ZipStreamSlot(self)


run_data_zip_limiter = ZipStreamLimiter()


async def release_after_stream(
    stream: AsyncGenerator[bytes, None], slot: ZipStreamSlot
) -> AsyncGenerator[bytes, None]:
    """Yield `stream` and free `slot` when it ends, fails or is cancelled."""
    try:
        async for chunk in stream:
            yield chunk
    finally:
        slot.release()


async def iterate_blocking(iterator):
    loop = asyncio.get_running_loop()
    DONE = object()
    while True:
        obj = await loop.run_in_executor(None, next, iterator, DONE)
        if obj is DONE:
            break
        yield obj


async def iter_files_zip_attr_async(
    files: Generator[Coroutine[StorageStreamDownloader, None, None], Any, None],
):
    """
    Iterates over a generator of `StorageStreamDownloader` objects and
    yields file attributes required for zipping.

    Args:
        files: A generator of `StorageStreamDownloader` objects.

    Yields:
        A tuple containing the file attributes required for zipping:
        - File name
        - Last modified timestamp
        - File mode (S_IFREG | 0o600)
        - File size (ZIP_AUTO)
        - File contents (generator)

    """

    async def contents(stream_obj: StorageStreamDownloader):
        async for chunk in iterate_blocking(stream_obj.chunks()):
            yield chunk

    async def download_file_async(
        stream_obj_coro: Coroutine[StorageStreamDownloader, None, None],
    ) -> StreamZipFile:

        stream_obj: StorageStreamDownloader = await stream_obj_coro  # type: ignore[func-returns-value, assignment]
        return (
            stream_obj.name,  # type: ignore[attr-defined]
            stream_obj.properties.last_modified,  # type: ignore[attr-defined]
            S_IFREG | 0o600,
            ZIP_AUTO(stream_obj.size),  # type: ignore[attr-defined]
            contents(stream_obj),
        )

    window = get_prefetch_files_limit()
    pending: deque[asyncio.Task[StreamZipFile]] = deque()
    exhausted = False
    try:
        while True:
            # Keep at most `window` downloaders open ahead of the file being
            # zipped: each one holds its first segment in memory.
            while not exhausted and len(pending) < window:
                try:
                    file = await anext(files)  # type: ignore[call-overload]
                except StopAsyncIteration:
                    exhausted = True
                    break
                pending.append(asyncio.create_task(download_file_async(file)))
            if not pending:
                break
            # Files are yielded in order, so a consumed downloader is released
            # as soon as the zip stream moves to the next file.
            yield await pending.popleft()
    finally:
        for task in pending:
            task.cancel()


async def stream_zip_from_azure_files_async(
    files: Generator[Coroutine[StorageStreamDownloader, None, None], Any, None],
):
    """
    Streams a zip file from Azure files.

    Args:
        files: A generator of `StorageStreamDownloader` objects.

    Returns:
        A streaming zip file.

    """
    async for b in async_stream_zip(iter_files_zip_attr_async(files)):
        yield b
