from __future__ import annotations

import asyncio
from collections import OrderedDict
from collections.abc import AsyncIterator, Callable, Hashable, Iterable
from pathlib import Path
from typing import TypeVar, cast
from urllib.parse import quote

_T = TypeVar("_T")

FORCED_DOWNLOAD_FILE_EXTENSIONS = {".h5", ".hdf5"}


def get_download_content_disposition(file_name: str) -> str | None:
    """Return an attachment disposition for file types that must be downloaded."""
    if Path(file_name).suffix.lower() not in FORCED_DOWNLOAD_FILE_EXTENSIONS:
        return None

    quoted_file_name = quote(file_name, safe="")
    if quoted_file_name != file_name:
        return f"attachment; filename*=utf-8''{quoted_file_name}"
    return f'attachment; filename="{file_name}"'


async def iterate_blocking(iterator: Iterable[_T]) -> AsyncIterator[_T]:
    """Iterate a blocking iterator in a thread to avoid blocking the event loop."""
    loop = asyncio.get_running_loop()
    done = object()
    iterator = iter(iterator)
    while True:
        item = await loop.run_in_executor(None, next, iterator, done)
        if item is done:
            break
        yield cast(_T, item)


class ChunkCache:
    """LRU cache of the chunks read from one remote file, bounded in bytes.

    h5py reads the same small blocks (metadata, b-tree nodes) many times while
    serving one request: they are kept, up to `max_bytes` in all. Chunks larger
    than `max_chunk_bytes` (dataset content) are never kept.
    """

    def __init__(
        self,
        max_bytes: int = 8 * 1024 * 1024,
        max_chunk_bytes: int = 1024 * 1024,
    ) -> None:
        self.max_bytes = max_bytes
        self.max_chunk_bytes = max_chunk_bytes
        self._chunks: OrderedDict[Hashable, bytes] = OrderedDict()
        self._size = 0

    @property
    def size(self) -> int:
        return self._size

    def get_or_read(self, key: Hashable, read: Callable[[], bytes]) -> bytes:
        if key in self._chunks:
            self._chunks.move_to_end(key)
            return self._chunks[key]
        content = read()
        if len(content) <= self.max_chunk_bytes:
            self._chunks[key] = content
            self._size += len(content)
            while self._size > self.max_bytes:
                _, evicted = self._chunks.popitem(last=False)
                self._size -= len(evicted)
        return content
