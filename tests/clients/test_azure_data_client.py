# pylint: disable=protected-access, no-member, redefined-outer-name
import asyncio
from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock, call, patch
from urllib.parse import parse_qs, urlsplit

import pytest
from azure.core.exceptions import ResourceExistsError, ResourceNotFoundError
from azure.storage.fileshare import (
    FileSasPermissions,
    ShareDirectoryClient,
    generate_file_sas,
)
from pytest import MonkeyPatch

from clients.azure import DataAzureClient
from clients.azure.data import FolderCreationError
from clients.azure.stream import RUN_DATA_DOWNLOAD_SEGMENT_SIZE
from clients.data_client import ProjectDataDirectoryNotFound
from clients.data_models import ProjectFile
from data_lifecycle.storage_types import StorageRole
from path import IncorrectDataFilePath

from ..mocks.azure import factories as azure_factories


@pytest.fixture
def client(monkeypatch: MonkeyPatch):
    monkeypatch.setenv("AZURE_RESOURCE_GROUP_NAME", "resource_group_name")
    monkeypatch.setenv("AZURE_SUBSCRIPTION_ID", "ID")
    monkeypatch.setenv("AZURE_STORAGE_ACCOUNT", "storageaccount")
    with patch("clients.azure._storage.StorageManagementClient"):
        return DataAzureClient()


@pytest.fixture
def cool_client(monkeypatch: MonkeyPatch):
    monkeypatch.setenv("AZURE_RESOURCE_GROUP_NAME", "resource_group_name")
    monkeypatch.setenv("AZURE_SUBSCRIPTION_ID", "ID")
    monkeypatch.setenv("AZURE_STORAGE_ACCOUNT", "storageaccount")
    monkeypatch.setenv("AZURE_STORAGE_FILESHARE_COOL", "cool-fileshare")
    with patch("clients.azure._storage.StorageManagementClient"):
        return DataAzureClient(storage_role=StorageRole.COOL)


@pytest.fixture(autouse=True)
def setenv(monkeypatch: MonkeyPatch):
    monkeypatch.setenv("AZURE_STORAGE_FILESHARE", "fileshare")


def _mock_base_storage_init(self):
    self.storage_account_name = "storageaccount"
    self._storage_key = "storage-key"


def test_init_uses_hot_fileshare(monkeypatch: MonkeyPatch):
    monkeypatch.setenv("AZURE_STORAGE_FILESHARE", "hot-fileshare")
    monkeypatch.setenv("AZURE_STORAGE_FILESHARE_COOL", "cool-fileshare")
    with patch(
        "clients.azure.data.BaseStorageAzureClient.__init__", autospec=True
    ) as base_init_mock:
        base_init_mock.side_effect = _mock_base_storage_init
        client = DataAzureClient()
    assert client.share_name == "hot-fileshare"
    assert client.storage_role == StorageRole.HOT


def test_init_uses_cool_fileshare(monkeypatch: MonkeyPatch):
    monkeypatch.setenv("AZURE_STORAGE_FILESHARE", "hot-fileshare")
    monkeypatch.setenv("AZURE_STORAGE_FILESHARE_COOL", "cool-fileshare")
    with patch(
        "clients.azure.data.BaseStorageAzureClient.__init__", autospec=True
    ) as base_init_mock:
        base_init_mock.side_effect = _mock_base_storage_init
        client = DataAzureClient(storage_role=StorageRole.COOL)
    assert client.share_name == "cool-fileshare"
    assert client.storage_role == StorageRole.COOL


def test_init_raises_for_unsupported_storage_role(monkeypatch: MonkeyPatch):
    monkeypatch.setenv("AZURE_STORAGE_FILESHARE", "hot-fileshare")
    with patch(
        "clients.azure.data.BaseStorageAzureClient.__init__", autospec=True
    ) as base_init_mock:
        base_init_mock.side_effect = _mock_base_storage_init
        with pytest.raises(ValueError, match="Unsupported storage role"):
            DataAzureClient(storage_role="WARM")  # type: ignore[arg-type]


@pytest.mark.parametrize("client_fixture", ["client", "cool_client"])
def test_download_run_file_uses_share_file_client(request, client_fixture):
    client = request.getfixturevalue(client_fixture)
    filepath = "/projects/project/runs/run/raw_data/résultat final.h5"
    with patch("clients.azure.data.ShareFileClient.from_connection_string") as factory:
        file = client.download_run_file(filepath)

    factory.assert_called_once_with(
        conn_str=client._storage_connection_string,
        share_name=client.share_name,
        file_path=filepath,
    )
    assert file.file_client is factory.return_value


@pytest.mark.parametrize(
    ("dir_path", "expected_path"),
    [
        (
            "projects/project/documents",
            ["projects", "project", "documents", "file.txt"],
        ),
        ("", ["file.txt"]),
        (
            "/projects/project/documents/",
            ["projects", "project", "documents", "file.txt"],
        ),
    ],
)
def test_generate_sas_url_passes_credentials_path_and_lifetime(
    client: DataAzureClient, dir_path, expected_path
):
    before = datetime.now(UTC)
    with patch("clients.azure.data.generate_file_sas", return_value="sas") as signer:
        url = client._generate_sas_url(
            dir_path, "file.txt", FileSasPermissions(read=True)
        )
    after = datetime.now(UTC)

    kwargs = signer.call_args.kwargs
    assert kwargs["account_name"] == client.storage_account_name
    assert kwargs["account_key"] == client._storage_key
    assert kwargs["share_name"] == client.share_name
    assert kwargs["file_path"] == expected_path
    assert urlsplit(url).path == f"/fileshare/{'/'.join(expected_path)}"
    assert before <= kwargs["start"] <= after
    assert kwargs["expiry"] - kwargs["start"] == timedelta(minutes=5)


@pytest.mark.parametrize(
    ("client_fixture", "operation", "expected_permissions"),
    [
        ("client", "run_read", "r"),
        ("client", "run_admin", "rcwd"),
        ("cool_client", "run_admin", "r"),
        ("client", "documents", "rd"),
        ("cool_client", "documents", "r"),
        ("client", "upload", "cw"),
    ],
)
@pytest.mark.parametrize("directory_prefix", ["", "/"])
def test_generate_real_file_sas(
    request, client_fixture, operation, expected_permissions, directory_prefix
):
    client = request.getfixturevalue(client_fixture)
    # A dummy base64 key allows signing locally without Azure credentials or requests.
    client._storage_key = "dGVzdC1zdG9yYWdlLWtleQ=="
    file_name = "résultat final.h5"
    signed_strings = []

    def sign(**kwargs):
        return generate_file_sas(**kwargs, sts_hook=signed_strings.append)

    with patch("clients.azure.data.generate_file_sas", side_effect=sign):
        if operation == "upload":
            with patch(
                "clients.azure.data._get_projects_path", return_value="projects"
            ):
                url = client.generate_project_documents_upload_sas_url(
                    "project", file_name
                )
            directory = "projects/project/documents"
        elif operation == "documents":
            directory = "projects/project/documents"
            url = client.generate_project_documents_sas_url(
                directory_prefix + directory, file_name
            )
        else:
            directory = "projects/project/runs/run/raw_data"
            url = client.generate_run_data_sas_url(
                directory_prefix + directory,
                file_name,
                is_admin=operation == "run_admin",
            )

    assert urlsplit(url).path == f"/{client.share_name}/{directory}/{file_name}"
    query = parse_qs(urlsplit(url).query)
    assert query["sp"] == [expected_permissions]
    assert query["sr"] == ["f"]
    assert query["sig"][0]
    start = datetime.fromisoformat(query["st"][0])
    expiry = datetime.fromisoformat(query["se"][0])
    assert expiry - start == timedelta(minutes=5)
    assert (
        f"/file/storageaccount/{client.share_name}/{directory}/{file_name}\n"
        in signed_strings[0]
    )
    if operation.startswith("run"):
        assert query["rscd"] == [
            "attachment; filename*=utf-8''r%C3%A9sultat%20final.h5"
        ]
    else:
        assert "rscd" not in query


def test_delete_project_directory_removes_nested_files_and_directories(
    client: DataAzureClient,
):
    raw_data_file_client = MagicMock()
    raw_data_dir_client = MagicMock()
    raw_data_dir_client.list_directories_and_files.return_value = [
        {"name": "nested.txt", "is_directory": False}
    ]
    raw_data_dir_client.get_file_client.return_value = raw_data_file_client

    run_dir_client = MagicMock()
    run_dir_client.list_directories_and_files.return_value = [
        {"name": "raw_data", "is_directory": True}
    ]
    run_dir_client.get_subdirectory_client.return_value = raw_data_dir_client

    runs_dir_client = MagicMock()
    runs_dir_client.list_directories_and_files.return_value = [
        {"name": "run-1", "is_directory": True}
    ]
    runs_dir_client.get_subdirectory_client.return_value = run_dir_client

    root_file_client = MagicMock()
    root_dir_client = MagicMock()
    root_dir_client.list_directories_and_files.return_value = [
        {"name": "runs", "is_directory": True},
        {"name": "readme.txt", "is_directory": False},
    ]
    root_dir_client.get_subdirectory_client.return_value = runs_dir_client
    root_dir_client.get_file_client.return_value = root_file_client

    with patch(
        "clients.azure.data.ShareDirectoryClient.from_connection_string",
        return_value=root_dir_client,
    ):
        client.delete_project_directory("project-01")

    raw_data_file_client.delete_file.assert_called_once()
    raw_data_dir_client.delete_directory.assert_called_once()
    run_dir_client.delete_directory.assert_called_once()
    runs_dir_client.delete_directory.assert_called_once()
    root_file_client.delete_file.assert_called_once()
    root_dir_client.delete_directory.assert_called_once()


def test_get_project_directory_stats_counts_nested_files(
    client: DataAzureClient,
):
    raw_data_dir_client = MagicMock()
    raw_data_dir_client.list_directories_and_files.return_value = [
        {"name": "nested.txt", "is_directory": False, "size": 456}
    ]

    run_dir_client = MagicMock()
    run_dir_client.list_directories_and_files.return_value = [
        {"name": "raw_data", "is_directory": True}
    ]
    run_dir_client.get_subdirectory_client.return_value = raw_data_dir_client

    runs_dir_client = MagicMock()
    runs_dir_client.list_directories_and_files.return_value = [
        {"name": "run-1", "is_directory": True}
    ]
    runs_dir_client.get_subdirectory_client.return_value = run_dir_client

    root_dir_client = MagicMock()
    root_dir_client.list_directories_and_files.return_value = [
        {"name": "runs", "is_directory": True},
        {"name": "readme.txt", "is_directory": False, "size": 123},
    ]
    root_dir_client.get_subdirectory_client.return_value = runs_dir_client

    with patch(
        "clients.azure.data.ShareDirectoryClient.from_connection_string",
        return_value=root_dir_client,
    ):
        stats = client.get_project_directory_stats("project-01")

    assert stats.file_count == 2
    assert stats.total_size == 579


def test_get_project_directory_stats_returns_zero_for_empty_fileshare_project(
    client: DataAzureClient,
):
    root_dir_client = MagicMock()
    root_dir_client.list_directories_and_files.return_value = []

    with patch(
        "clients.azure.data.ShareDirectoryClient.from_connection_string",
        return_value=root_dir_client,
    ):
        stats = client.get_project_directory_stats("project-01")

    assert stats.file_count == 0
    assert stats.total_size == 0


def test_get_project_directory_stats_raises_when_fileshare_root_is_missing(
    client: DataAzureClient,
):
    root_dir_client = MagicMock()
    root_dir_client.list_directories_and_files.side_effect = ResourceNotFoundError(
        "not found"
    )

    with (
        patch(
            "clients.azure.data.ShareDirectoryClient.from_connection_string",
            return_value=root_dir_client,
        ),
        pytest.raises(ProjectDataDirectoryNotFound),
    ):
        client.get_project_directory_stats("project-01")


def test_get_project_directory_stats_raises_when_fileshare_child_is_missing(
    client: DataAzureClient,
):
    child_dir_client = MagicMock()
    child_dir_client.list_directories_and_files.side_effect = ResourceNotFoundError(
        "not found"
    )

    root_dir_client = MagicMock()
    root_dir_client.list_directories_and_files.return_value = [
        {"name": "runs", "is_directory": True},
    ]
    root_dir_client.get_subdirectory_client.return_value = child_dir_client

    with (
        patch(
            "clients.azure.data.ShareDirectoryClient.from_connection_string",
            return_value=root_dir_client,
        ),
        pytest.raises(ProjectDataDirectoryNotFound),
    ):
        client.get_project_directory_stats("project-01")


def test_get_project_documents_with_prefix(
    client: DataAzureClient, monkeypatch: MonkeyPatch
):
    monkeypatch.setenv("DATA_PROJECTS_LOCATION_PREFIX", "/prefix")
    _list_files_recursive_mock = MagicMock(
        return_value=(
            p
            for p in [
                ProjectFile(
                    name="file-1.txt",
                    last_modified=datetime(2022, 6, 22, 11, 22, 33, tzinfo=UTC),
                    size=222,
                    path="/prefix/project/documents/file-1.txt",
                )
            ]
        )
    )
    with patch.object(client, "_list_files", _list_files_recursive_mock):
        files = list(client.get_project_documents("project"))
        assert _list_files_recursive_mock.call_args[0] == ("/prefix/project/documents",)
        assert len(files) == 1
        assert isinstance(files[0], ProjectFile)
        assert files[0].path == "/prefix/project/documents/file-1.txt"


def test_generate_project_documents_sas_url(
    client: DataAzureClient,
    monkeypatch: MonkeyPatch,
):
    with patch("clients.azure.data.generate_file_sas") as generate_file_sas_mock:
        generate_file_sas_mock.return_value = "params=params"
        monkeypatch.setenv("AZURE_STORAGE_ACCOUNT", "storage")

        url = client.generate_project_documents_sas_url(
            dir_path="dir_path",
            file_name="hello.txt",
        )

    # pylint: disable=line-too-long
    assert (
        url
        == "https://storageaccount.file.core.windows.net/fileshare/dir_path/hello.txt?params=params"
    )
    mock_kwargs = generate_file_sas_mock.call_args.kwargs
    assert mock_kwargs["share_name"] == "fileshare"
    assert mock_kwargs["file_path"] == ["dir_path", "hello.txt"]
    assert mock_kwargs["permission"].read is True
    assert mock_kwargs["permission"].delete is True
    assert mock_kwargs["permission"].create is False
    assert mock_kwargs["permission"].write is False


def test_generate_project_documents_sas_url_disables_delete_for_cool_storage(
    cool_client: DataAzureClient,
):
    with patch("clients.azure.data.generate_file_sas") as generate_file_sas_mock:
        generate_file_sas_mock.return_value = "params=params"
        cool_client.generate_project_documents_sas_url(
            dir_path="dir_path",
            file_name="hello.txt",
        )

    mock_kwargs = generate_file_sas_mock.call_args.kwargs
    assert mock_kwargs["permission"].read is True
    assert mock_kwargs["permission"].delete is False
    assert mock_kwargs["permission"].create is False
    assert mock_kwargs["permission"].write is False


def test_generate_project_documents_sas_url_does_not_force_hdf5_download(
    client: DataAzureClient,
):
    with patch("clients.azure.data.generate_file_sas") as generate_file_sas_mock:
        generate_file_sas_mock.return_value = "params=params"

        client.generate_project_documents_sas_url(
            dir_path="dir_path",
            file_name="data.hdf5",
        )

    mock_kwargs = generate_file_sas_mock.call_args.kwargs
    assert mock_kwargs["content_disposition"] is None


@patch("clients.azure.data._get_projects_path")
def test_generate_project_documents_upload_sas_url(
    _get_projects_path_mock: MagicMock,
    client: DataAzureClient,
    monkeypatch: MonkeyPatch,
):
    with patch("clients.azure.data.generate_file_sas") as generate_file_sas_mock:
        generate_file_sas_mock.return_value = "params=params"
        monkeypatch.setenv("AZURE_STORAGE_ACCOUNT", "storage")
        _get_projects_path_mock.return_value = "projects"

        url = client.generate_project_documents_upload_sas_url(
            project_name="project",
            file_name="hello.txt",
        )

    # pylint: disable=line-too-long
    assert (
        url
        == "https://storageaccount.file.core.windows.net/fileshare/projects/project/documents/hello.txt?params=params"
    )
    mock_kwargs = generate_file_sas_mock.call_args.kwargs
    assert mock_kwargs["share_name"] == "fileshare"
    assert mock_kwargs["file_path"] == ["projects", "project", "documents", "hello.txt"]
    assert mock_kwargs["permission"].read is False
    assert mock_kwargs["permission"].delete is False
    assert mock_kwargs["permission"].create is True
    assert mock_kwargs["permission"].write is True


@patch("clients.azure.data._get_projects_path")
def test_generate_project_documents_upload_sas_url_raises_for_cool_storage(
    _get_projects_path_mock: MagicMock,
    cool_client: DataAzureClient,
):
    with patch("clients.azure.data.generate_file_sas") as generate_file_sas_mock:
        generate_file_sas_mock.return_value = "params=params"
        _get_projects_path_mock.return_value = "projects"

        with pytest.raises(PermissionError):
            cool_client.generate_project_documents_upload_sas_url(
                project_name="project",
                file_name="hello.txt",
            )

    generate_file_sas_mock.assert_not_called()


@pytest.mark.parametrize(
    ("is_admin"),
    (True, False),
)
def test_generate_run_data_sas_url(
    client: DataAzureClient,
    monkeypatch: MonkeyPatch,
    is_admin: bool,
):
    with patch("clients.azure.data.generate_file_sas") as generate_file_sas_mock:
        generate_file_sas_mock.return_value = "params=params"
        monkeypatch.setenv("AZURE_STORAGE_ACCOUNT", "storage")

        url = client.generate_run_data_sas_url(
            dir_path="dir_path",
            file_name="hello.txt",
            is_admin=is_admin,
        )

    assert (
        url
        == "https://storageaccount.file.core.windows.net/fileshare/dir_path/hello.txt?params=params"
    )
    mock_kwargs = generate_file_sas_mock.call_args.kwargs
    assert mock_kwargs["share_name"] == "fileshare"
    assert mock_kwargs["file_path"] == ["dir_path", "hello.txt"]
    assert mock_kwargs["permission"].read is True
    assert mock_kwargs["permission"].create == is_admin
    assert mock_kwargs["permission"].delete == is_admin
    assert mock_kwargs["permission"].write == is_admin
    assert mock_kwargs["content_disposition"] is None


@pytest.mark.parametrize(
    ("file_name", "content_disposition"),
    [
        ("data.h5", 'attachment; filename="data.h5"'),
        ("data.HDF5", 'attachment; filename="data.HDF5"'),
        (
            "résultat final.h5",
            "attachment; filename*=utf-8''r%C3%A9sultat%20final.h5",
        ),
    ],
)
def test_generate_run_data_sas_url_forces_hdf5_download(
    client: DataAzureClient,
    file_name: str,
    content_disposition: str,
):
    with patch("clients.azure.data.generate_file_sas") as generate_file_sas_mock:
        generate_file_sas_mock.return_value = "params=params"

        client.generate_run_data_sas_url(
            dir_path="dir_path",
            file_name=file_name,
            is_admin=False,
        )

    mock_kwargs = generate_file_sas_mock.call_args.kwargs
    assert mock_kwargs["content_disposition"] == content_disposition


def test_generate_run_data_sas_url_disables_write_for_cool_storage(
    cool_client: DataAzureClient,
):
    with patch("clients.azure.data.generate_file_sas") as generate_file_sas_mock:
        generate_file_sas_mock.return_value = "params=params"
        cool_client.generate_run_data_sas_url(
            dir_path="dir_path",
            file_name="hello.txt",
            is_admin=True,
        )

    mock_kwargs = generate_file_sas_mock.call_args.kwargs
    assert mock_kwargs["permission"].read is True
    assert mock_kwargs["permission"].create is False
    assert mock_kwargs["permission"].delete is False
    assert mock_kwargs["permission"].write is False


def test_generate_project_directory_token_raises_for_cool_storage_with_write_permissions(
    cool_client: DataAzureClient,
):
    with (
        patch.object(cool_client, "_generate_share_sas_token") as sas_token_mock,
        pytest.raises(PermissionError),
    ):
        cool_client.generate_project_directory_token(
            project_name="project-name",
            permission={
                "read": True,
                "list": True,
                "write": True,
                "delete": True,
                "add": True,
                "create": True,
            },
        )

    sas_token_mock.assert_not_called()


def test_generate_project_directory_token_allows_read_permissions_for_cool_storage(
    cool_client: DataAzureClient,
):
    with patch.object(cool_client, "_generate_share_sas_token") as sas_token_mock:
        cool_client.generate_project_directory_token(
            project_name="project-name",
            permission={
                "read": True,
                "list": True,
            },
        )

    permissions = sas_token_mock.call_args.args[0]
    assert permissions.read is True
    assert permissions.list is True
    assert permissions.write is False
    assert permissions.delete is False
    assert permissions.add is False
    assert permissions.create is False


def test_generate_project_directory_token_force_write_allows_write_permissions_for_cool_storage(
    cool_client: DataAzureClient,
):
    with patch.object(cool_client, "_generate_share_sas_token") as sas_token_mock:
        cool_client.generate_project_directory_token(
            project_name="project-name",
            permission={
                "read": True,
                "list": True,
                "write": True,
                "delete": True,
                "add": True,
                "create": True,
            },
            force_write=True,
        )

    permissions = sas_token_mock.call_args.args[0]
    assert permissions.read is True
    assert permissions.list is True
    assert permissions.write is True
    assert permissions.delete is True
    assert permissions.add is True
    assert permissions.create is True


@patch("clients.azure.data.ShareDirectoryClient")
@patch("clients.azure.data.ShareFileClient")
def test_list_files_recursive_without_detailed_info(
    share_file_client: MagicMock,
    share_directory_client: MagicMock,
    client: DataAzureClient,
):
    files_and_folders__root = [
        {"name": "file-1.txt", "is_directory": False, "size": 123},
        {"name": "directory-1", "is_directory": True},
    ]
    files_and_folders__dir_1 = [
        {"name": "file-2.txt", "is_directory": False, "size": 124},
    ]
    share_directory_client.from_connection_string.return_value = share_directory_client
    share_file_client.from_connection_string.return_value = share_file_client

    share_directory_client.list_directories_and_files.side_effect = [
        files_and_folders__root,
        files_and_folders__dir_1,
    ]

    gen = client._list_files_recursive_async(dir_path="/")
    files_list = []
    while True:
        try:
            files_list.append(asyncio.run(gen.__anext__()))
        except StopAsyncIteration:
            break

    assert len(files_list) == 2
    assert all(isinstance(file, ProjectFile) for file in files_list)
    assert len(share_directory_client.list_directories_and_files.call_args) == 2
    assert (
        share_directory_client.from_connection_string.call_args_list[0][1][
            "directory_path"
        ]
        == "/"
    )
    assert (
        share_directory_client.from_connection_string.call_args_list[1][1][
            "directory_path"
        ]
        == "/directory-1"
    )
    assert all(file.last_modified is None for file in files_list)


@patch("clients.azure.data.ShareDirectoryClient")
@patch("clients.azure.data.ShareFileClient")
def test_list_files_recursive_with_detailed_info(
    share_file_client: MagicMock,
    share_directory_client: MagicMock,
    client: DataAzureClient,
):
    files_and_folders__root = [
        {"name": "file-1.txt", "is_directory": False, "size": 123},
        {"name": "directory-1", "is_directory": True},
    ]
    files_and_folders__dir_1 = [
        {"name": "file-2.txt", "is_directory": False, "size": 124},
    ]
    share_directory_client.from_connection_string.return_value = share_directory_client
    share_file_client.from_connection_string.return_value = share_file_client

    share_directory_client.list_directories_and_files.side_effect = [
        files_and_folders__root,
        files_and_folders__dir_1,
    ]
    share_file_client.get_file_properties.side_effect = [
        azure_factories.file_properties_factory(
            name="file-1.txt",
            last_modified=datetime(2022, 6, 22, 11, 22, 33, tzinfo=UTC),
            size=123,
            path="/file-1.txt",
        ),
        azure_factories.file_properties_factory(
            name="file-3.txt",
            last_modified=datetime(2022, 6, 22, 11, 22, 33, tzinfo=UTC),
            size=123,
            path="directory-1/file-2.txt",
        ),
    ]

    files = client._list_files_recursive_async(
        dir_path="/", fetch_detailed_information=True
    )
    files_list = []
    while True:
        try:
            files_list.append(asyncio.run(files.__anext__()))
        except StopAsyncIteration:
            break

    assert len(files_list) == 2
    assert all(isinstance(file, ProjectFile) for file in files_list)
    assert len(share_directory_client.list_directories_and_files.call_args) == 2
    assert (
        share_directory_client.from_connection_string.call_args_list[0][1][
            "directory_path"
        ]
        == "/"
    )
    assert (
        share_directory_client.from_connection_string.call_args_list[1][1][
            "directory_path"
        ]
        == "/directory-1"
    )


def test_init_project_directory(client: DataAzureClient, monkeypatch: MonkeyPatch):
    monkeypatch.setenv("DATA_PROJECTS_LOCATION_PREFIX", "projects")
    share_directory_client_mock = MagicMock(spec=ShareDirectoryClient)
    with patch(
        "clients.azure.data.ShareDirectoryClient",
        new=MagicMock(
            **{"from_connection_string.return_value": share_directory_client_mock}
        ),
    ) as mock:
        client.init_project_directory("My Project")
        # Test project name to slug conversion
        assert (
            mock.from_connection_string.call_args.kwargs["directory_path"]
            == "projects/my-project"
        )
    share_directory_client_mock.create_directory.assert_called_once()
    share_directory_client_mock.create_subdirectory.assert_has_calls(
        [call("documents"), call("runs")]
    )


@pytest.mark.parametrize("error_type", (ResourceNotFoundError, ResourceExistsError))
def test_init_project_directory_raise_error(
    error_type: Exception,
    client: DataAzureClient,
):
    share_directory_client_mock = MagicMock(
        spec=ShareDirectoryClient, **{"create_directory.side_effect": error_type}
    )
    has_errored = False
    with patch(
        "clients.azure.data.ShareDirectoryClient",
        new=MagicMock(
            **{"from_connection_string.return_value": share_directory_client_mock}
        ),
    ):
        try:
            client.init_project_directory("myproject")
        except FolderCreationError:
            has_errored = True
    assert has_errored


def test_init_run_directory(client: DataAzureClient, monkeypatch: MonkeyPatch):
    monkeypatch.setenv("DATA_PROJECTS_LOCATION_PREFIX", "projects")
    share_directory_client_mock = MagicMock(spec=ShareDirectoryClient)
    with patch(
        "clients.azure.data.ShareDirectoryClient",
        new=MagicMock(
            **{"from_connection_string.return_value": share_directory_client_mock}
        ),
    ) as mock:
        client.init_run_directory("myrun", "My Project")
        # Test project name to slug conversion
        assert (
            mock.from_connection_string.call_args.kwargs["directory_path"]
            == "projects/my-project/runs/myrun"
        )
    share_directory_client_mock.create_directory.assert_called_once()
    share_directory_client_mock.create_subdirectory.assert_has_calls(
        [call("raw_data"), call("processed_data")], any_order=True
    )


@pytest.mark.parametrize("error_type", (ResourceNotFoundError, ResourceExistsError))
def test_init_run_directory_raise_error(
    error_type: Exception,
    client: DataAzureClient,
):
    share_directory_client_mock = MagicMock(
        spec=ShareDirectoryClient, **{"create_directory.side_effect": error_type}
    )
    has_errored = False
    with patch(
        "clients.azure.data.ShareDirectoryClient",
        new=MagicMock(
            **{"from_connection_string.return_value": share_directory_client_mock}
        ),
    ):
        try:
            client.init_run_directory("myproject", "myrun")
        except FolderCreationError:
            has_errored = True
    assert has_errored


def test_change_run_name(client: DataAzureClient, monkeypatch: MonkeyPatch):
    monkeypatch.setenv("DATA_PROJECTS_LOCATION_PREFIX", "projects")
    with patch.object(client, "_rename_directory") as mock:
        client.rename_run_directory("myrun", "My Project", "myrun2")
        mock.assert_called_once_with(
            directory_path="projects/my-project/runs/myrun",
            new_directory_path="projects/my-project/runs/myrun2",
        )


def test_change_project_name(client: DataAzureClient, monkeypatch: MonkeyPatch):
    monkeypatch.setenv("DATA_PROJECTS_LOCATION_PREFIX", "projects")
    with patch.object(client, "_rename_directory") as mock:
        client.rename_project_directory("Old project", "New project")
        mock.assert_called_once_with(
            directory_path="projects/old-project",
            new_directory_path="projects/new-project",
        )


def test_rename_directory(client: DataAzureClient, monkeypatch: MonkeyPatch):
    share_directory_client_mock = MagicMock(spec=ShareDirectoryClient)
    with patch(
        "clients.azure.data.ShareDirectoryClient",
        new=MagicMock(
            **{"from_connection_string.return_value": share_directory_client_mock}
        ),
    ) as mock:
        client._rename_directory("oldpath", "newpath")
        assert (
            mock.from_connection_string.call_args.kwargs["directory_path"] == "oldpath"
        )
    share_directory_client_mock.rename_directory.assert_called_once_with(
        new_name="newpath", overwrite=False
    )


@pytest.mark.parametrize("error_type", (ResourceNotFoundError, ResourceExistsError))
def test_change_run_name_raise_error(
    error_type: Exception,
    client: DataAzureClient,
):
    share_directory_client_mock = MagicMock(
        spec=ShareDirectoryClient, **{"rename_directory.side_effect": error_type}
    )
    has_errored = False
    with patch(
        "clients.azure.data.ShareDirectoryClient",
        new=MagicMock(
            **{"from_connection_string.return_value": share_directory_client_mock}
        ),
    ):
        try:
            client.rename_run_directory("myproject", "myrun", "myrun2")
        except FolderCreationError:
            has_errored = True
    assert has_errored


def test_is_project_data_available_returns_true(
    client: DataAzureClient,
):
    with (
        patch.object(
            ShareDirectoryClient,
            "list_directories_and_files",
            return_value=[
                {"name": "run1", "is_directory": True},
                {"name": "run2", "is_directory": True},
            ],
        ),
        patch.object(
            ShareDirectoryClient,
            "get_subdirectory_client",
            return_value=MagicMock(
                list_directories_and_files=lambda: [{"name": "file1"}]
            ),
        ),
    ):
        result = client.is_project_data_available("test_project")
        assert result


@patch("clients.azure.data.DataAzureClient.init_project_directory")
def test_is_project_data_available_when_project_dir_not_exist(
    init_project_directory_mock: MagicMock,
    client: DataAzureClient,
):
    with patch.object(
        ShareDirectoryClient,
        "list_directories_and_files",
        side_effect=ResourceNotFoundError,
    ):
        result = client.is_project_data_available("test_project")
        init_project_directory_mock.assert_called_once_with("test_project")
        assert not result


def test_is_project_data_available_when_run_dir_empty(
    client: DataAzureClient,
):
    with (
        patch.object(
            ShareDirectoryClient,
            "list_directories_and_files",
            return_value=[{"name": "run1", "is_directory": True}],
        ),
        patch.object(
            ShareDirectoryClient,
            "get_subdirectory_client",
            return_value=MagicMock(list_directories_and_files=list),
        ),
    ):
        result = client.is_project_data_available("test_project")
        assert not result


@patch("clients.azure.data.DataAzureClient.init_run_directory")
def test_is_project_data_available_when_run_dir_not_exists(
    init_run_directory_mock: MagicMock,
    client: DataAzureClient,
):
    with (
        patch.object(
            ShareDirectoryClient,
            "list_directories_and_files",
            return_value=[{"name": "run1", "is_directory": True}],
        ),
        patch.object(
            ShareDirectoryClient,
            "get_subdirectory_client",
            return_value=MagicMock(
                list_directories_and_files=MagicMock(side_effect=ResourceNotFoundError)
            ),
        ),
    ):
        result = client.is_project_data_available("test_project")
        assert not result
        init_run_directory_mock.assert_called_once_with("run1", "test_project")


@patch("clients.azure.data.ShareDirectoryClient")
@patch("clients.azure.data.ShareFileClient")
def test__iter_directory_files_directory(
    mock_file_client: MagicMock,
    mock_dir_client: MagicMock,
    client: DataAzureClient,
):
    async def gen_async():
        yield ProjectFile(name="file-1", path="/1", size=123)

    with patch.object(
        client,
        "_list_files_recursive_async",
        MagicMock(return_value=gen_async()),
    ):
        mock_dir_client.from_connection_string.return_value.exists.return_value = True

        gen = client._iter_directory_files_async("project1/run1")
        while True:
            try:
                asyncio.run(gen.__anext__())
            except StopAsyncIteration:
                break

        assert len(mock_file_client.from_connection_string.call_args_list) == 1
        assert (
            mock_file_client.from_connection_string.call_args_list[0][1]["file_path"]
            == "/1"
        )


@pytest.mark.parametrize(
    "folder",
    ["/projects/other/runs/run1/raw_data", "../../../other", "sub/../../x"],
)
def test_get_run_files_folders_refuses_folder_outside_run_data(
    client: DataAzureClient, monkeypatch: MonkeyPatch, folder: str
):
    monkeypatch.setenv("DATA_PROJECTS_LOCATION_PREFIX", "projects")
    with (
        patch.object(client, "_list_files") as list_files_mock,
        pytest.raises(IncorrectDataFilePath),
    ):
        client.get_run_files_folders("project", "run1", "raw_data", folder)
    list_files_mock.assert_not_called()


def test_get_run_files_folders_lists_sub_folder(
    client: DataAzureClient, monkeypatch: MonkeyPatch
):
    monkeypatch.setenv("DATA_PROJECTS_LOCATION_PREFIX", "projects")
    with patch.object(client, "_list_files", return_value=[]) as list_files_mock:
        client.get_run_files_folders("project", "run1", "raw_data", "sub/dir")
    list_files_mock.assert_called_once_with(
        "projects/project/runs/run1/raw_data/sub/dir"
    )


@patch("clients.azure.data.ShareFileClient")
def test_iter_directory_files_async_bounds_download_segment_size(
    share_file_client: MagicMock, client: DataAzureClient
):
    async def list_files(_dir_path):
        yield ProjectFile(name="file.txt", path="dir/file.txt", size=1)

    async def collect():
        files = client._iter_directory_files_async("dir")
        downloads = [download async for download in files]
        for download in downloads:
            download.close()
        return downloads

    with patch.object(client, "_list_files_recursive_async", list_files):
        downloads = asyncio.run(collect())

    assert len(downloads) == 1
    kwargs = share_file_client.from_connection_string.call_args[1]
    assert kwargs["file_path"] == "dir/file.txt"
    assert kwargs["max_single_get_size"] == RUN_DATA_DOWNLOAD_SEGMENT_SIZE
    assert kwargs["max_chunk_get_size"] == RUN_DATA_DOWNLOAD_SEGMENT_SIZE
