import asyncio
from datetime import UTC, datetime
from stat import S_IFREG

import pytest

from clients.azure.stream import (
    MAX_PREFETCH_FILES,
    ZipStreamLimiter,
    get_prefetch_files_limit,
    iter_files_zip_attr_async,
    release_after_stream,
    stream_zip_from_azure_files_async,
)


# Mock StorageStreamDownloader class for testing
class MockStorageStreamDownloader:
    def __init__(self, name, last_modified, size):
        self.name = name
        self.properties = MockProperties(last_modified)
        self.size = size

    def chunks(self):
        # Mock implementation for chunks()
        yield b"chunk1"


class MockProperties:
    def __init__(self, last_modified):
        self.last_modified = last_modified


async def get_files_async():
    async def get_file_async(f):
        return f

    for file in [
        MockStorageStreamDownloader("file1.txt", datetime(2022, 1, 1, tzinfo=UTC), 100),
        MockStorageStreamDownloader("file2.txt", datetime(2022, 1, 2, tzinfo=UTC), 200),
        MockStorageStreamDownloader("file3.txt", datetime(2022, 1, 3, tzinfo=UTC), 300),
    ]:
        yield get_file_async(file)


def async_gen_to_sync(generator):
    while True:
        try:
            n = generator.__anext__()
            yield asyncio.run(n)
        except StopAsyncIteration:
            break


def test_iter_files_zip_attr():
    # Call iter_files_zip_attr function
    result = list(async_gen_to_sync(iter_files_zip_attr_async(get_files_async())))

    # Check the result
    assert len(result) == 3
    assert result[0][0] == "file1.txt"
    assert result[0][1] == datetime(2022, 1, 1, tzinfo=UTC)
    assert result[0][2] == S_IFREG | 0o600
    assert list(async_gen_to_sync(result[0][4])) == [b"chunk1"]


def test_stream_zip_from_azure_files():
    # Call stream_zip_from_azure_files function
    generator = stream_zip_from_azure_files_async(get_files_async())

    # Check the result
    bytes_list = list(async_gen_to_sync(generator))
    assert bytes_list
    assert isinstance(bytes_list[0], bytes)


def _collect(generator):
    async def run():
        return [item async for item in generator]

    return asyncio.run(run())


def test_iter_files_zip_attr_bounds_downloads_ahead(monkeypatch):
    monkeypatch.setenv("FILESHARE_DOWNLOAD_CONCURRENT_FILES_LIMIT", "3")
    started: list[int] = []
    max_ahead = 0

    async def files():
        for index in range(20):

            async def download(index=index):
                started.append(index)
                return MockStorageStreamDownloader(
                    f"file{index}.txt", datetime(2022, 1, 1, tzinfo=UTC), 1
                )

            yield download()

    async def run():
        nonlocal max_ahead
        names = []
        async for file in iter_files_zip_attr_async(files()):
            names.append(file[0])
            # Let scheduled downloads run before measuring.
            await asyncio.sleep(0)
            max_ahead = max(max_ahead, len(started) - len(names))
        return names

    names = asyncio.run(run())

    assert names == [f"file{index}.txt" for index in range(20)]
    assert max_ahead <= 3


@pytest.mark.parametrize(
    ("value", "expected"),
    [(None, 4), ("2", 2), ("50", MAX_PREFETCH_FILES), ("0", 4), ("abc", 4)],
)
def test_get_prefetch_files_limit(monkeypatch, value, expected):
    if value is None:
        monkeypatch.delenv("FILESHARE_DOWNLOAD_CONCURRENT_FILES_LIMIT", raising=False)
    else:
        monkeypatch.setenv("FILESHARE_DOWNLOAD_CONCURRENT_FILES_LIMIT", value)
    assert get_prefetch_files_limit() == expected


def test_iter_files_zip_attr_cancels_pending_downloads_on_close(monkeypatch):
    monkeypatch.setenv("FILESHARE_DOWNLOAD_CONCURRENT_FILES_LIMIT", "4")
    cancelled: list[int] = []

    async def files():
        for index in range(10):

            async def download(index=index):
                if index > 0:
                    try:
                        await asyncio.sleep(10)
                    except asyncio.CancelledError:
                        cancelled.append(index)
                        raise
                return MockStorageStreamDownloader(
                    f"file{index}.txt", datetime(2022, 1, 1, tzinfo=UTC), 1
                )

            yield download()

    async def run():
        generator = iter_files_zip_attr_async(files())
        await anext(generator)
        await asyncio.sleep(0)
        await generator.aclose()
        await asyncio.sleep(0)

    asyncio.run(run())

    assert sorted(cancelled) == [1, 2, 3]


def test_zip_stream_limiter():
    limiter = ZipStreamLimiter(limit=2)
    first = limiter.try_acquire()
    second = limiter.try_acquire()

    assert first is not None and second is not None
    assert limiter.try_acquire() is None

    first.release()
    first.release()  # idempotent
    assert limiter.active == 1
    assert limiter.try_acquire() is not None
    assert limiter.try_acquire() is None


def test_zip_stream_limiter_reads_limit_from_env(monkeypatch):
    monkeypatch.setenv("RUN_DATA_ZIP_MAX_CONCURRENT_STREAMS", "1")
    limiter = ZipStreamLimiter()
    assert limiter.try_acquire() is not None
    assert limiter.try_acquire() is None


def test_release_after_stream_frees_slot_on_error():
    limiter = ZipStreamLimiter(limit=1)
    slot = limiter.try_acquire()
    assert slot is not None

    async def failing_stream():
        yield b"a"
        raise RuntimeError("boom")

    with pytest.raises(RuntimeError):
        _collect(release_after_stream(failing_stream(), slot))

    assert limiter.active == 0
