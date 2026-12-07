"""Test routes in api.data.
Some routes may be tested in tests.main
(older tests that haven't been migrated to this module)"""

from unittest import mock

import h5grove.fastapi_utils as h5grove_fastapi
import h5py  # type: ignore[import-untyped]
import numpy as np
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from api.hdf5 import (
    DEFAULT_MAX_SELECTION_BYTES,
    get_max_selection_bytes,
    resolve_filepath,
    router,
)
from auth import get_current_user
from path import IncorrectDataFilePath, RunDataTypeRef


@pytest.fixture(autouse=True)
def authenticate_user(app: FastAPI):
    app.dependency_overrides[get_current_user] = lambda: mock.MagicMock()


@pytest.mark.parametrize(
    "route",
    [route.path for route in router.routes],  # type: ignore
)
@mock.patch("api.hdf5.RunDataTypeRef.from_path")
def test_422_when_wrong_data_path(
    fn_mock: mock.MagicMock, route: str, client: TestClient
):
    fn_mock.side_effect = IncorrectDataFilePath("test")

    response = client.get(f"{route}?file=/&query=/")

    assert response.status_code == 422


@mock.patch(
    "api.hdf5.RunDataTypeRef.from_path",
    new=mock.MagicMock(return_value=RunDataTypeRef("project-01", "run-01", "raw_data")),
)
@mock.patch("api.hdf5.DataAzureClient")
def test_calls_download_run_file(
    data_azure_client_mock: mock.MagicMock, client: TestClient
):
    download_run_file_mock = mock.MagicMock()
    data_azure_client_mock.return_value.download_run_file = download_run_file_mock

    # mocking download_run_file_mock should raise an OSError
    # because it will try to open on a MagicMock
    with pytest.raises(OSError):
        client.get("/hdf5/meta?file=/filepath&query=/")

    download_run_file_mock.assert_called_once_with("/filepath")


@pytest.fixture
def hdf5_file(tmp_path):
    filepath = tmp_path / "data.h5"
    with h5py.File(filepath, "w") as f:
        f.create_dataset("values", data=[1, 2, 3])
    return str(filepath)


@pytest.mark.parametrize(
    "endpoint",
    ["attr", "attr/", "data", "data/", "meta", "meta/", "stats", "stats/"],
)
@mock.patch(
    "api.hdf5.RunDataTypeRef.from_path",
    new=mock.MagicMock(return_value=RunDataTypeRef("project-01", "run-01", "raw_data")),
)
@mock.patch("api.hdf5.DataAzureClient")
def test_serves_endpoint_without_redirect(
    data_azure_client_mock: mock.MagicMock,
    endpoint: str,
    hdf5_file: str,
    client: TestClient,
):
    data_azure_client_mock.return_value.download_run_file.return_value = hdf5_file

    response = client.get(
        f"/hdf5/{endpoint}?file=/filepath&path=/values", follow_redirects=False
    )

    assert response.status_code == 200


@pytest.mark.parametrize("endpoint", ["paths", "paths/"])
@mock.patch(
    "api.hdf5.RunDataTypeRef.from_path",
    new=mock.MagicMock(return_value=RunDataTypeRef("project-01", "run-01", "raw_data")),
)
@mock.patch("api.hdf5.DataAzureClient")
def test_serves_paths_without_redirect(
    data_azure_client_mock: mock.MagicMock,
    endpoint: str,
    hdf5_file: str,
    client: TestClient,
):
    data_azure_client_mock.return_value.download_run_file.return_value = hdf5_file

    response = client.get(
        f"/hdf5/{endpoint}?file=/filepath&path=/", follow_redirects=False
    )

    assert response.status_code == 200
    assert response.json() == ["/", "/values"]


@mock.patch(
    "api.hdf5.RunDataTypeRef.from_path",
    new=mock.MagicMock(return_value=RunDataTypeRef("project-01", "run-01", "raw_data")),
)
@mock.patch("api.hdf5.DataAzureClient")
def test_meta_returns_compound_members_as_array(
    data_azure_client_mock: mock.MagicMock, tmp_path, client: TestClient
):
    """H5Web parses members as an array and fails on the whole group otherwise."""
    filepath = tmp_path / "compound.h5"
    with h5py.File(filepath, "w") as f:
        f["compound"] = np.array([(1, 2.5)], dtype=[("id", "i4"), ("val", "f8")])
    data_azure_client_mock.return_value.download_run_file.return_value = str(filepath)

    response = client.get(
        "/hdf5/meta?file=/filepath&path=/compound", follow_redirects=False
    )

    members = response.json()["type"]["members"]
    assert [member["name"] for member in members] == ["id", "val"]


@pytest.fixture
def large_hdf5_file(tmp_path):
    filepath = tmp_path / "large.h5"
    with h5py.File(filepath, "w") as f:
        f.create_dataset(
            "values", data=np.arange(100 * 50, dtype="float64").reshape(100, 50)
        )
    return str(filepath)


@pytest.mark.parametrize("endpoint", ["data", "data/", "stats", "stats/"])
@pytest.mark.parametrize(
    ("selection", "status_code"),
    [
        (None, 413),  # whole dataset: 40 000 bytes
        ("0:100, 0:10", 413),  # 8 000 bytes
        ("0:10, 0:10", 200),  # 800 bytes
        ("5", 200),  # one row: 400 bytes
        ("0:100:20,:", 200),  # 5 rows: 2 000 bytes
    ],
)
@mock.patch(
    "api.hdf5.RunDataTypeRef.from_path",
    new=mock.MagicMock(return_value=RunDataTypeRef("project-01", "run-01", "raw_data")),
)
@mock.patch("api.hdf5.DataAzureClient")
def test_refuses_selection_larger_than_limit(
    data_azure_client_mock: mock.MagicMock,
    endpoint: str,
    selection: str | None,
    status_code: int,
    large_hdf5_file: str,
    client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
):
    monkeypatch.setattr(h5grove_fastapi.settings, "max_selection_bytes", 4000)
    data_azure_client_mock.return_value.download_run_file.return_value = large_hdf5_file
    params = {"file": "/filepath", "path": "/values"}
    if selection is not None:
        params["selection"] = selection

    response = client.get(f"/hdf5/{endpoint}", params=params)

    assert response.status_code == status_code, response.content


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (None, DEFAULT_MAX_SELECTION_BYTES),
        ("1024", 1024),
        ("0", DEFAULT_MAX_SELECTION_BYTES),
        ("x", DEFAULT_MAX_SELECTION_BYTES),
    ],
)
def test_get_max_selection_bytes(monkeypatch: pytest.MonkeyPatch, value, expected):
    if value is None:
        monkeypatch.delenv("HDF5_MAX_SELECTION_BYTES", raising=False)
    else:
        monkeypatch.setenv("HDF5_MAX_SELECTION_BYTES", value)
    assert get_max_selection_bytes() == expected


@mock.patch("api.hdf5.DataAzureClient")
def test_resolve_filepath_opens_a_new_file_each_time(
    data_azure_client_mock: mock.MagicMock,
):
    download_run_file_mock = data_azure_client_mock.return_value.download_run_file
    download_run_file_mock.side_effect = [mock.MagicMock(), mock.MagicMock()]

    first = resolve_filepath("/filepath")
    second = resolve_filepath("/filepath")

    assert first is not second
    assert download_run_file_mock.call_count == 2


def test_max_selection_bytes_is_set_on_h5grove():
    assert h5grove_fastapi.settings.max_selection_bytes == get_max_selection_bytes()
