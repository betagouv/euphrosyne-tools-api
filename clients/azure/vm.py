import concurrent.futures
import datetime
import logging
import os
import re
import typing
from dataclasses import dataclass
from typing import Any, Literal

from azure.core.exceptions import ResourceNotFoundError
from azure.core.polling import LROPoller
from azure.identity import DefaultAzureCredential
from azure.mgmt.compute import ComputeManagementClient
from azure.mgmt.compute.models import VirtualMachine
from azure.mgmt.resource.deployments import DeploymentsMgmtClient
from azure.mgmt.resource.deployments.models import DeploymentExtended
from azure.mgmt.resource.templatespecs import TemplateSpecsClient
from dotenv import load_dotenv
from slugify import slugify

from clients import VMSizes
from clients.version import Version

load_dotenv()

logger = logging.getLogger(__name__)

PROJECT_TYPE_VM_SIZE: dict[VMSizes | None, str] = {
    None: "Standard_B8ms",  # default
    VMSizes.IMAGERY: "Standard_B20ms",
    VMSizes.IMAGERY_LARGE: "Standard_E16s_v5",
    VMSizes.TOMOGRAPHY: "Standard_NV12ads_A10_v5",
}

DeploymentStatus = Literal[
    "NotSpecified",
    "Accepted",
    "Running",
    "Ready",
    "Creating",
    "Created",
    "Canceled",
    "Failed",
    "Succeeded",
    "Updating",
]

SecurityType = Literal["Standard", "TrustedLaunch"]

# Number of versions of each image definition kept when purging the gallery.
DEFAULT_IMAGE_VERSIONS_TO_KEEP = 3

_GALLERY_IMAGE_VERSION_ID_REGEX = re.compile(
    r"/galleries/(?P<gallery>[^/]+)/images/(?P<definition>[^/]+)"
    r"/versions/(?P<version>[^/]+)$",
    re.IGNORECASE,
)


class DeploymentNotFound(Exception):
    pass


class VMNotFound(Exception):
    pass


class ImageDefinitionNotFound(Exception):
    pass


class ImageCreationError(Exception):
    pass


@dataclass
class ImageVersionsPurgePlan:
    """Outcome of the analysis of the versions of an image definition.

    - `to_delete`: old versions that can be deleted.
    - `kept`: the most recent versions, always kept.
    - `in_use`: old versions kept because an existing VM was created from them.
    - `ignored`: versions whose name is not a `major.minor.patch` version. They
      cannot be ordered, so they are never deleted.
    """

    image_definition: str
    to_delete: list[str]
    kept: list[str]
    in_use: list[str]
    ignored: list[str]


@dataclass
class AzureVMDeploymentProperties:
    project_name: str
    username: str
    password: str
    deployment_process: LROPoller[DeploymentExtended]
    vm_size: VMSizes | None = None


@dataclass
class AzureCaptureDeploymentProperties:
    project_name: str
    version: str
    deployment_process: LROPoller[DeploymentExtended]


class VMAzureClient:
    def __init__(self):
        self.resource_group_name = os.environ["AZURE_RESOURCE_GROUP_NAME"]
        credentials = DefaultAzureCredential()

        self.template_specs_name = os.environ["AZURE_TEMPLATE_SPECS_NAME"]
        self.template_specs_image_gallery = os.environ["AZURE_IMAGE_GALLERY"]
        self.template_specs_image_definition = os.environ["AZURE_IMAGE_DEFINITION"]
        self.resource_prefix = os.environ.get("AZURE_RESOURCE_PREFIX")

        self._resource_mgmt_client = DeploymentsMgmtClient(
            credentials, os.environ["AZURE_SUBSCRIPTION_ID"]
        )
        self._compute_mgmt_client = ComputeManagementClient(
            credentials, os.environ["AZURE_SUBSCRIPTION_ID"]
        )
        self._template_specs_client = TemplateSpecsClient(
            credentials, os.environ["AZURE_SUBSCRIPTION_ID"]
        )

    @property
    def _vm_size_parameters_override(self) -> dict[VMSizes | None, dict[str, str]]:
        return {
            VMSizes.TOMOGRAPHY: {
                "location": "polandcentral",
                "vnetName": f"{self.resource_prefix}-polandcentral-vm-vnet",
                "subnetName": f"{self.resource_prefix}-polandcentral-vm-subnet",
                "subnetResourceGroupName": self.resource_group_name,
            }
        }

    def list_vms(
        self,
        exclude_regex_patterns: list[str] | None = None,
        created_before: datetime.datetime | None = None,
    ) -> list[str]:
        if not exclude_regex_patterns:
            exclude_regex_patterns = []

        def filter_func(vm: VirtualMachine) -> bool:
            filters = []
            filters.append(
                not any(
                    re.match(regexp, typing.cast(str, vm.name))
                    for regexp in exclude_regex_patterns
                )
            )
            if created_before:
                filters.append(vm.time_created < created_before)  # type: ignore
            return all(filters)

        vms = self._compute_mgmt_client.virtual_machines.list(self.resource_group_name)
        filtered_vms = filter(
            filter_func,
            vms,
        )
        return [vm.name for vm in filtered_vms]  # type: ignore

    def get_vm(self, project_name: str):
        """Retrieves VM information with project name."""
        try:
            return self._compute_mgmt_client.virtual_machines.get(
                resource_group_name=self.resource_group_name,
                vm_name=_project_name_to_vm_name(project_name),
            )
        except ResourceNotFoundError as error:
            raise VMNotFound from error

    def delete_deployment(self, project_name: str):
        return self._resource_mgmt_client.deployments.begin_delete(
            resource_group_name=self.resource_group_name,
            deployment_name=slugify(project_name),
        )

    def get_deployment_status(self, project_name: str) -> DeploymentStatus:
        """Retrieves VM information."""
        deployment = self._get_latest_ongoing_deployment_for_project(
            project_name=project_name
        )
        if not deployment:
            raise DeploymentNotFound()
        return deployment.properties.provisioning_state  # type: ignore

    def _get_latest_ongoing_deployment_for_project(
        self, project_name: str
    ) -> DeploymentExtended | None:
        """Retrieves the latest ongoing deployment for a project.
        If no deployment is found, returns None."""
        deployments = self._get_ongoing_deployments()
        project_deployments = [
            deployment
            for deployment in deployments
            if _get_project_name_from_deployment(deployment.name)  # type: ignore
            == slugify(project_name)
        ]

        def sort_func(deployment: DeploymentExtended) -> datetime.datetime:
            if deployment.properties and deployment.properties.timestamp:
                ts: datetime.datetime = deployment.properties.timestamp
                return ts
            return datetime.datetime.min.replace(tzinfo=datetime.UTC)

        sorted_deployments = sorted(project_deployments, key=sort_func, reverse=True)

        if not sorted_deployments:
            return None
        return sorted_deployments[0]

    def _get_ongoing_deployments(self) -> list[DeploymentExtended]:
        statuses = [
            "Accepted",
            "Creating",
            "Created",
            "Deleting",
            "Running",
            "Ready",
            "Updating",
        ]

        deployments = []

        with concurrent.futures.ThreadPoolExecutor(max_workers=5) as executor:
            future_to_status = {
                executor.submit(
                    self._resource_mgmt_client.deployments.list_by_resource_group,
                    self.resource_group_name,
                    filter=f"provisioningState eq '{status}'",
                ): status
                for status in statuses
            }
            for future in concurrent.futures.as_completed(future_to_status):
                deployments += future.result()
        return deployments

    def deploy_vm(
        self,
        project_name: str,
        vm_size: VMSizes | None = None,
        spec_version: str | None = None,
        image_definition: str | None = None,
    ) -> AzureVMDeploymentProperties | None:
        """Deploys a VM based on Template Specs specified
        with AZURE_TEMPLATE_SPECS_NAME env variable.
        In both cases where the deployment is created or it has
        already been created before, the function returns None.
        """
        try:
            status = self.get_deployment_status(project_name)
            if status in ["Running", "Ready", "Accepted", "Creating", "Updating"]:
                return None
        except DeploymentNotFound:
            # No deployment found, ok
            pass

        if (
            image_definition
            and image_definition not in self.list_vm_image_definitions()
        ):
            raise ValueError(f"Image definition {image_definition} not found")
        template = self._get_template_specs(
            template_name=self.template_specs_name, version=spec_version
        )

        image_definition = image_definition or self.template_specs_image_definition
        parameters = {
            "vmName": slugify(project_name),
            "fileShareProjectFolder": slugify(project_name),
            "imageGallery": self.template_specs_image_gallery,
            "imageDefinition": image_definition,
            "resourcePrefix": self.resource_prefix,
            "storageAccountName": os.environ["AZURE_STORAGE_ACCOUNT"],
            "fileShareName": os.environ["AZURE_STORAGE_FILESHARE"],
            "accountName": os.environ["VM_LOGIN"],
            "accountPassword": os.environ["VM_PASSWORD"],
        }
        parameters["vmSize"] = PROJECT_TYPE_VM_SIZE[vm_size]
        # Azure rejects parameters that a template does not declare, and older
        # template versions do not have this one.
        if "securityType" in template.get("parameters", {}):
            parameters["securityType"] = self._get_image_security_type(image_definition)
        if vm_size and vm_size in self._vm_size_parameters_override:
            parameters.update(self._vm_size_parameters_override[vm_size])

        formatted_parameters = {k: {"value": v} for k, v in parameters.items()}
        poller = self._resource_mgmt_client.deployments.begin_create_or_update(
            resource_group_name=self.resource_group_name,
            deployment_name=_project_name_to_deployment_name(project_name),
            parameters={
                "properties": {
                    "template": template,
                    "parameters": formatted_parameters,
                    "mode": "Incremental",
                },
            },
        )
        return AzureVMDeploymentProperties(
            project_name=project_name,
            username=os.environ["VM_LOGIN"],
            password=os.environ["VM_PASSWORD"],
            vm_size=vm_size,
            deployment_process=poller,
        )

    def delete_vm(self, project_name: str) -> Literal["Failed", "Succeeded"]:
        try:
            operation = self._compute_mgmt_client.virtual_machines.begin_delete(
                resource_group_name=self.resource_group_name,
                vm_name=_project_name_to_vm_name(project_name),
            )
        except ResourceNotFoundError as error:
            raise VMNotFound from error
        operation.result()
        return operation.status()

    def create_new_image_version(
        self,
        project_name: str,
        version: str | None = None,
        image_definition: str | None = None,
    ):
        """
        Will use the given vm to create a new specialized image of this image and save it
        to the image gallery with the given version. If no version is given, the latest
        version will be used and incremented by 1. If no image_definition is given, the
        default one will be used.
        """
        vm_name = _project_name_to_vm_name(project_name)
        template = self._get_template_specs(template_name="captureVMSpec")

        if image_definition:
            try:
                self._compute_mgmt_client.gallery_images.get(
                    resource_group_name=self.resource_group_name,
                    gallery_name=self.template_specs_image_gallery,
                    gallery_image_name=image_definition,
                )
            except ResourceNotFoundError:
                logger.info("Image %s not found, creating it...", image_definition)
                default_image = self._compute_mgmt_client.gallery_images.get(
                    resource_group_name=self.resource_group_name,
                    gallery_name=self.template_specs_image_gallery,
                    gallery_image_name=self.template_specs_image_definition,
                )
                source_vm = self.get_vm(project_name)
                poller = self._compute_mgmt_client.gallery_images.begin_create_or_update(
                    resource_group_name=self.resource_group_name,
                    gallery_name=self.template_specs_image_gallery,
                    gallery_image_name=image_definition,
                    gallery_image={
                        "location": default_image.location,
                        "os_state": default_image.os_state,
                        "os_type": default_image.os_type,
                        "hyper_v_generation": default_image.hyper_v_generation,
                        "features": _security_type_to_image_features(source_vm),
                        "identifier": {
                            "publisher": default_image.identifier.publisher,
                            "offer": default_image.identifier.offer,
                            "sku": f"euphro-{self.template_specs_image_gallery}-{image_definition}",
                        },
                    },
                )
                poller.result()
                if poller.status() != "Succeeded":
                    raise ImageCreationError(
                        f"Failed to create image {image_definition}"
                    )
                logger.info("Image %s created", image_definition)

        if version is None:
            version = self.get_latest_image_version(
                image_definition=image_definition
                or self.template_specs_image_definition
            )
            version = self.get_next_image_version(version)

        parameters = {
            "vmName": vm_name,
            "version": version,
            "galleryName": self.template_specs_image_gallery,
            "imageDefinitionName": image_definition
            or self.template_specs_image_definition,
        }

        formatted_parameters = {k: {"value": v} for k, v in parameters.items()}

        poller = self._resource_mgmt_client.deployments.begin_create_or_update(
            resource_group_name=self.resource_group_name,
            deployment_name=f"updatevmimage_{vm_name}_{version}",
            parameters={
                "properties": {
                    "template": template,
                    "parameters": formatted_parameters,
                    "mode": "Incremental",
                },
            },
        )

        return AzureCaptureDeploymentProperties(
            project_name=vm_name,
            version=version,
            deployment_process=poller,
        )

    def _get_template_specs(
        self, template_name: str, version: str | None = None
    ) -> dict[str, Any]:
        """
        Get template specs in a python dict format.
        If no version is passed, the latest one will be used.

        Parameters:
        -----------
        template_name: str
            Name of the template on Azure
        version: str
            Version of the Azure Template Specs

        Returns:
        --------
        dict[str, Any]
            Template Specs
        """

        if version is None:
            template_spec = self._template_specs_client.template_specs.get(
                resource_group_name=self.resource_group_name,
                template_spec_name=template_name,
                expand="versions",
            )

            version = max(
                template_spec.versions.keys(),
                key=lambda s: [int(u) for u in s.split(".")],
            )

        return self._template_specs_client.template_spec_versions.get(
            resource_group_name=self.resource_group_name,
            template_spec_name=template_name,
            template_spec_version=version,
        ).main_template

    def _get_image_security_type(self, image_definition: str) -> SecurityType:
        """Returns the security type a VM must use to be deployed from an image
        definition. Azure refuses the deployment if they do not match."""
        image = self._compute_mgmt_client.gallery_images.get(
            resource_group_name=self.resource_group_name,
            gallery_name=self.template_specs_image_gallery,
            gallery_image_name=image_definition,
        )
        for feature in image.features or []:
            if feature.name == "SecurityType" and feature.value == "TrustedLaunch":
                return "TrustedLaunch"
        return "Standard"

    def list_vm_image_definitions(self) -> list[str]:
        """List VM image definitions, except default one."""
        images = self._compute_mgmt_client.gallery_images.list_by_gallery(
            resource_group_name=self.resource_group_name,
            gallery_name=self.template_specs_image_gallery,
        )
        return [
            image.name
            for image in images
            if image.name != self.template_specs_image_definition
            # all images except the default one
        ]

    def delete_vm_image_definition(self, image_definition: str) -> LROPoller:
        """Delete image definition."""
        try:
            return self._compute_mgmt_client.gallery_images.begin_delete(
                resource_group_name=self.resource_group_name,
                gallery_name=self.template_specs_image_gallery,
                gallery_image_name=image_definition,
            )
        except ResourceNotFoundError as error:
            raise ImageDefinitionNotFound() from error

    def delete_vm_image_definition_versions(
        self,
        image_definition: str,
    ) -> list[tuple[str, LROPoller]]:
        """Delete image definition."""
        return [
            (
                version.name,
                self._compute_mgmt_client.gallery_image_versions.begin_delete(
                    resource_group_name=self.resource_group_name,
                    gallery_name=self.template_specs_image_gallery,
                    gallery_image_name=image_definition,
                    gallery_image_version_name=version.name,
                ),
            )
            for version in self._compute_mgmt_client.gallery_image_versions.list_by_gallery_image(
                resource_group_name=self.resource_group_name,
                gallery_name=self.template_specs_image_gallery,
                gallery_image_name=image_definition,
            )
        ]

    def get_image_versions_in_use(self) -> set[tuple[str, str]]:
        """Returns the (image definition, version) pairs of the gallery used by the
        existing VMs. Names are lower-cased since Azure resource names are case
        insensitive.

        Raises if the VMs cannot be listed: callers must not guess what is unused."""
        in_use: set[tuple[str, str]] = set()
        for vm in self._compute_mgmt_client.virtual_machines.list(
            self.resource_group_name
        ):
            image_reference = vm.storage_profile and vm.storage_profile.image_reference
            if not image_reference or not image_reference.id:
                continue
            match = _GALLERY_IMAGE_VERSION_ID_REGEX.search(image_reference.id)
            if not match or (
                match["gallery"].lower() != self.template_specs_image_gallery.lower()
            ):
                continue
            version = match["version"]
            if version.lower() == "latest":
                # The VM follows the latest version, `exact_version` is the one it got.
                version = image_reference.exact_version or ""
            if version:
                in_use.add((match["definition"].lower(), version))
        return in_use

    def list_all_vm_image_definitions(self) -> list[str]:
        """List all the VM image definitions, default one included."""
        return [
            self.template_specs_image_definition,
            *self.list_vm_image_definitions(),
        ]

    def plan_image_versions_purge(
        self,
        image_definition: str,
        keep: int = DEFAULT_IMAGE_VERSIONS_TO_KEEP,
        versions_in_use: set[tuple[str, str]] | None = None,
    ) -> ImageVersionsPurgePlan:
        """Lists the versions of an image definition that can be deleted: all but the
        `keep` most recent ones and the ones used by an existing VM.
        Does not delete anything.

        Parameters:
        -----------
        image_definition: str
            Name of the image definition
        keep: int
            Number of most recent versions to keep, at least 1 (the latest version
            is never deleted).
        versions_in_use: set[tuple[str, str]] | None
            Result of `get_image_versions_in_use`, fetched if not given. Pass it to
            avoid listing VMs again for each image definition.
        """
        if keep < 1:
            raise ValueError("At least the latest image version must be kept.")
        if versions_in_use is None:
            versions_in_use = self.get_image_versions_in_use()

        parsed_versions: list[Version] = []
        ignored: list[str] = []
        for version in self._get_image_versions(
            gallery_name=self.template_specs_image_gallery,
            gallery_image_name=image_definition,
        ):
            try:
                parsed_versions.append(Version(version))
            except ValueError:
                ignored.append(version)

        parsed_versions.sort()
        recent = [str(v) for v in parsed_versions[-keep:]]
        old = [str(v) for v in parsed_versions[:-keep]]
        in_use = [
            version
            for version in old
            if (image_definition.lower(), version) in versions_in_use
        ]
        return ImageVersionsPurgePlan(
            image_definition=image_definition,
            to_delete=[version for version in old if version not in in_use],
            kept=recent,
            in_use=in_use,
            ignored=ignored,
        )

    def purge_image_versions(
        self, plan: ImageVersionsPurgePlan
    ) -> list[tuple[str, LROPoller]]:
        """Deletes the versions listed in `plan.to_delete`. Returns the version names
        and their deletion pollers."""
        return [
            (
                version,
                self._compute_mgmt_client.gallery_image_versions.begin_delete(
                    resource_group_name=self.resource_group_name,
                    gallery_name=self.template_specs_image_gallery,
                    gallery_image_name=plan.image_definition,
                    gallery_image_version_name=version,
                ),
            )
            for version in plan.to_delete
        ]

    def _get_image_versions(
        self, gallery_name: str, gallery_image_name: str
    ) -> list[str]:
        """
        Fetch the versions available of a given image in a given gallery

        Parameters:
        -----------
        gallery_name: str
            Name of the gallery
        gallery_image_name: str
            Name of the image

        Returns:
        --------
        list[str]
            List of versions available
        """
        image_versions = (
            self._compute_mgmt_client.gallery_image_versions.list_by_gallery_image(
                resource_group_name=self.resource_group_name,
                gallery_name=gallery_name,
                gallery_image_name=gallery_image_name,
            )
        )
        return [str(img_version.name) for img_version in image_versions]

    def get_latest_image_version(self, image_definition: str) -> str:
        """
        For the configured image gallery and image definition,
        get the latest version available

        Parameters:
        -----------
        image_definition: str
            Name of the image definition

        Returns:
        str
            Latest version available, default to 1.0.0 if none is available
        """
        versions = self._get_image_versions(
            gallery_name=self.template_specs_image_gallery,
            gallery_image_name=image_definition,
        )
        if len(versions) <= 0:
            return "1.0.0"

        parsed_versions: list[Version] = []
        for version in versions:
            try:
                parsed_versions.append(Version(version))
            except ValueError:
                pass

        parsed_versions = sorted(parsed_versions)
        latest_version = parsed_versions[-1]

        return str(latest_version)

    def get_next_image_version(self, version: str) -> str:
        """
        For the configured image gallery and image definition,
        get the next version available after the given version
        Parameters:
        -----------
        version: str
            Version to start from
        Returns:
        --------
        str
            Next version available
        """
        # Parse the version and raise error if not valid
        Version(version)
        version_components = version.split(".")
        version_components[-1] = str(int(version_components[-1]) + 1)

        return ".".join(version_components)


def wait_for_deployment_completeness(
    poller: LROPoller[DeploymentExtended],
) -> DeploymentExtended | None:
    deployment = poller.result()
    if (
        deployment.properties
        and deployment.properties.provisioning_state
        and deployment.properties.provisioning_state
        in (
            "Succeeded",
            "Running",
            "Ready",
        )
    ):
        return deployment
    return None


def _security_type_to_image_features(vm: VirtualMachine) -> list[dict[str, str]]:
    """Returns the image definition features matching the VM security type."""
    if vm.security_profile and vm.security_profile.security_type == "TrustedLaunch":
        return [{"name": "SecurityType", "value": "TrustedLaunch"}]
    return []


def _project_name_to_vm_name(project_name: str):
    """Returns a correct vm name (prefix added, slugified) based on a project name"""
    # pylint: disable=consider-using-f-string
    return "{}-vm-{}".format(os.getenv("AZURE_RESOURCE_PREFIX"), slugify(project_name))


def _project_name_to_deployment_name(project_name: str):
    timestamp = datetime.datetime.now(datetime.UTC).strftime("%Y%m%d%H%M%S")
    return f"{slugify(project_name)}-{timestamp}"


def _get_project_name_from_deployment(deployment_name: str):
    return "-".join(deployment_name.split("-")[:-1])
