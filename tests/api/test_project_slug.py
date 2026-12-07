import datetime
from unittest.mock import DEFAULT, MagicMock, patch

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from clients.azure import VMAzureClient
from clients.azure.vm import _project_name_to_deployment_name
from dependencies import (
    get_config_azure_client,
    get_guacamole_client,
    get_vm_azure_client,
)

NON_CANONICAL_SLUGS = ["project-01.", "Project-01", "PROJECT 01", "project_01"]


@pytest.fixture(name="vm_client")
def fixture_vm_client(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("AZURE_RESOURCE_GROUP_NAME", "resource_group_name")
    monkeypatch.setenv("AZURE_TEMPLATE_SPECS_NAME", "template_specs")
    monkeypatch.setenv("AZURE_IMAGE_GALLERY", "image_gallery")
    monkeypatch.setenv("AZURE_IMAGE_DEFINITION", "image_definition")
    monkeypatch.setenv("AZURE_SUBSCRIPTION_ID", "ID")
    monkeypatch.setenv("AZURE_RESOURCE_PREFIX", "test")
    with patch.multiple(
        "clients.azure.vm",
        DeploymentsMgmtClient=DEFAULT,
        ComputeManagementClient=DEFAULT,
        TemplateSpecsClient=DEFAULT,
    ):
        return VMAzureClient()


@pytest.mark.parametrize("slug", NON_CANONICAL_SLUGS)
def test_deploy_vm_does_not_start_second_deployment_for_slug_variant(
    app: FastAPI, client: TestClient, vm_client: VMAzureClient, slug: str
):
    ongoing_deployment = MagicMock(
        properties=MagicMock(
            provisioning_state="Running",
            timestamp=datetime.datetime.now(datetime.UTC),
        )
    )
    ongoing_deployment.name = _project_name_to_deployment_name("project-01")
    app.dependency_overrides[get_vm_azure_client] = lambda: vm_client
    app.dependency_overrides[get_config_azure_client] = lambda: MagicMock(
        get_project_vm_size=MagicMock(return_value=None),
        get_project_image_definition=MagicMock(return_value=None),
    )

    with (
        patch.object(
            vm_client, "_get_ongoing_deployments", return_value=[ongoing_deployment]
        ),
        patch.object(vm_client, "_get_template_specs") as get_template_specs,
        patch("fastapi.BackgroundTasks.add_task") as add_task,
    ):
        response = client.post(f"/deployments/{slug}")

    assert response.status_code == 202
    get_template_specs.assert_not_called()
    vm_client._resource_mgmt_client.deployments.begin_create_or_update.assert_not_called()
    add_task.assert_not_called()


@pytest.mark.parametrize("slug", NON_CANONICAL_SLUGS)
def test_deploy_vm_uses_canonical_slug(app: FastAPI, client: TestClient, slug: str):
    vm_client = MagicMock(deploy_vm=MagicMock(return_value=None))
    config_client = MagicMock(
        get_project_vm_size=MagicMock(return_value=None),
        get_project_image_definition=MagicMock(return_value=None),
    )
    app.dependency_overrides[get_vm_azure_client] = lambda: vm_client
    app.dependency_overrides[get_config_azure_client] = lambda: config_client

    response = client.post(f"/deployments/{slug}")

    assert response.status_code == 202
    vm_client.deploy_vm.assert_called_once_with(
        "project-01", vm_size=None, image_definition=None
    )
    config_client.get_project_vm_size.assert_called_once_with("project-01")
    config_client.get_project_image_definition.assert_called_once_with("project-01")


@pytest.mark.parametrize("slug", NON_CANONICAL_SLUGS)
def test_get_connection_link_uses_canonical_slug(
    app: FastAPI, client: TestClient, slug: str
):
    vm_client = MagicMock()
    guacamole_client = MagicMock(
        get_connection_by_name=MagicMock(return_value="1"),
        generate_connection_link=MagicMock(return_value="url"),
    )
    app.dependency_overrides[get_vm_azure_client] = lambda: vm_client
    app.dependency_overrides[get_guacamole_client] = lambda: guacamole_client

    response = client.get(f"/connect/{slug}")

    assert response.status_code == 200
    vm_client.get_vm.assert_called_once_with("project-01")
    guacamole_client.get_connection_by_name.assert_called_once_with("project-01")


def test_deployment_status_matches_slug_variant(vm_client: VMAzureClient):
    ongoing_deployment = MagicMock(properties=MagicMock(provisioning_state="Running"))
    ongoing_deployment.name = _project_name_to_deployment_name("project-01")

    with patch.object(
        vm_client, "_get_ongoing_deployments", return_value=[ongoing_deployment]
    ):
        assert vm_client.get_deployment_status("Project-01.") == "Running"
