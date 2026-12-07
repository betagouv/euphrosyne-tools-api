import base64
import hashlib
import hmac
import os
from datetime import datetime, timedelta

import requests
from dotenv import load_dotenv

from ..common import VMSizes
from .models import (
    GuacamoleAuthGenerateTokenResponse,
    GuacamoleConnectionCreateInput,
    GuacamoleConnectionCreateParametersData,
    GuacamoleConnectionsAndGroupsResponse,
    GuacamoleConnectionsListResponse,
    GuacamoleCreateUserInput,
    GuacamoleUserPermissionInput,
)

load_dotenv()

PARENT_IDENTIFIER_VM_SIZE: dict[VMSizes | None, str] = {
    None: "1",  # default
    VMSizes.TOMOGRAPHY: "1",
    # IMAGERY VMs
    VMSizes.IMAGERY: "2",
    VMSizes.IMAGERY_LARGE: "2",
}


class GuacamoleConnectionNotFound(Exception):
    pass


class GuacamoleHttpError(Exception):
    pass


class GuacamoleAuthenticationError(GuacamoleHttpError):
    pass


class GuacamoleClient:
    """Provides functions to interact with Guacamole REST API.
    Guacamole REST API doc is available at :
    https://github.com/ridvanaltun/guacamole-rest-api-documentation
    """

    def __init__(self):
        self._guamacole_root_url = os.environ["GUACAMOLE_ROOT_URL"]

    def _get_token(self, username: str, password: str) -> str:
        response = requests.post(
            f"{self._guamacole_root_url}/api/tokens",
            data={"username": username, "password": password},
            timeout=5,
        )

        if not response.ok:
            raise GuacamoleAuthenticationError(
                f"{response.text} [{response.status_code}]"
            )

        parsed_response = GuacamoleAuthGenerateTokenResponse.model_validate(
            response.json()
        )
        return parsed_response.auth_token

    def _get_admin_token(self):
        return self._get_token(
            os.environ["GUACAMOLE_ADMIN_USERNAME"],
            os.environ["GUACAMOLE_ADMIN_PASSWORD"],
        )

    def _list_connections(self, token: str) -> GuacamoleConnectionsListResponse:
        response = requests.get(
            f"{self._guamacole_root_url}/api/session/data/mysql/connections?token={token}",
            timeout=5,
        )
        return GuacamoleConnectionsListResponse.model_validate(response.json())

    def get_connection_by_name(self, name: str) -> str:
        token = self._get_admin_token()
        parsed_response = self._list_connections(token)

        for conn_id in parsed_response:
            conn = parsed_response[conn_id]
            if conn.name == name:
                return conn.identifier

        raise GuacamoleConnectionNotFound(f"Connection {name} not found")

    def get_user_connection_ids(self, username: str, token: str | None = None):
        """Return the identifiers of the connections the user has a permission on."""
        token = token or self._get_admin_token()
        response = requests.get(
            # pylint: disable=line-too-long
            f"{self._guamacole_root_url}/api/session/data/mysql/users/{username}/permissions?token={token}",
            timeout=5,
        )
        if not response.ok:
            raise GuacamoleHttpError(f"{response.text} [{response.status_code}]")
        permissions = response.json().get("connectionPermissions") or {}
        return [
            connection_id
            for connection_id, values in permissions.items()
            if "READ" in values
        ]

    def remove_user_from_other_connections(
        self, username: str, allowed_connection_names: set[str]
    ) -> list[str]:
        """Remove the user's READ permission on every connection whose name is not
        in `allowed_connection_names` (connections are named after projects).
        Returns the identifiers of the connections removed."""
        token = self._get_admin_token()
        connection_ids = self.get_user_connection_ids(username, token=token)
        if not connection_ids:
            return []
        connections = self._list_connections(token)
        to_remove = [
            connection_id
            for connection_id in connection_ids
            if connection_id not in connections.root
            or connections[connection_id].name not in allowed_connection_names
        ]
        if not to_remove:
            return []
        response = requests.patch(
            # pylint: disable=line-too-long
            f"{self._guamacole_root_url}/api/session/data/mysql/users/{username}/permissions?token={token}",
            json=[
                GuacamoleUserPermissionInput(
                    op="remove",
                    path=f"/connectionPermissions/{connection_id}",
                    value="READ",
                ).model_dump(by_alias=True)
                for connection_id in to_remove
            ],
            timeout=5,
        )
        if not response.ok:
            raise GuacamoleHttpError(f"{response.text} [{response.status_code}]")
        return to_remove

    def create_connection(
        self,
        name: str,
        ip_address: str,
        username: str,
        password: str,
        port: str = "3389",
        vm_size: VMSizes | None = None,
    ):  # pylint: disable=too-many-arguments
        """Creates a connection and returns its ID."""
        token = self._get_admin_token()
        parameters = GuacamoleConnectionCreateParametersData(
            port=port,
            hostname=ip_address,
            username=username,
            password=password,
            drive_name="Downloads",
            drive_path=f"/filetransfer/downloads/{name}",
        )
        input_data = GuacamoleConnectionCreateInput(
            parent_identifier=PARENT_IDENTIFIER_VM_SIZE[vm_size],
            name=name,
            protocol="rdp",
            parameters=parameters,
        )

        response = requests.post(
            f"{self._guamacole_root_url}/api/session/data/mysql/connections?token={token}",
            json=input_data.model_dump(by_alias=True),
            timeout=5,
        )
        if not response.ok:
            raise GuacamoleHttpError(f"{response.text} [{response.status_code}]")

    def delete_connection(self, name: str):
        token = self._get_admin_token()
        connection_id = self.get_connection_by_name(name)
        response = requests.delete(
            # pylint: disable=line-too-long
            f"{self._guamacole_root_url}/api/session/data/mysql/connections/{connection_id}?token={token}",
            timeout=5,
        )
        if response.ok:
            return
        if response.status_code == 404:
            raise GuacamoleConnectionNotFound()
        raise GuacamoleHttpError(f"{response.text} [{response.status_code}]")

    def assign_user_to_connection(self, connection_id: str, username: str):
        token = self._get_admin_token()
        # pylint: disable=line-too-long
        return requests.patch(
            f"{self._guamacole_root_url}/api/session/data/mysql/users/{username}/permissions?token={token}",
            json=[
                GuacamoleUserPermissionInput(
                    op="add",
                    path=f"/connectionPermissions/{connection_id}",
                    value="READ",
                ).model_dump(by_alias=True),
            ],
            timeout=5,
        )

    def create_user_if_absent(self, username: str):
        token = self._get_admin_token()

        user_detail_resp = requests.get(
            f"{self._guamacole_root_url}/api/session/data/mysql/users/{username}?token={token}",
            timeout=5,
        )
        if not user_detail_resp.ok:
            password = get_password_for_username(
                username, os.environ["GUACAMOLE_SECRET_KEY"]
            )

            input_data = GuacamoleCreateUserInput(username=username, password=password)
            requests.post(
                f"{self._guamacole_root_url}/api/session/data/mysql/users?token={token}",
                json=input_data.model_dump(by_alias=True),
                timeout=5,
            )

    def generate_connection_link(self, connection_id: str, user_id: str) -> str:
        token = self._get_token(
            username=user_id,
            password=get_password_for_username(
                username=user_id, key=os.environ["GUACAMOLE_SECRET_KEY"]
            ),
        )
        bytes_to_encode = bytes(f"{connection_id}\x00c\x00mysql", "utf-8")
        client_identifier = base64.b64encode(bytes_to_encode).decode("utf-8")
        return f"{os.environ['GUACAMOLE_ROOT_URL']}/#/client/{client_identifier}?token={token}"

    def get_connections_and_groups(self) -> GuacamoleConnectionsAndGroupsResponse:
        token = self._get_admin_token()

        resp = requests.get(
            f"{self._guamacole_root_url}/api/session/data/mysql/connectionGroups/ROOT/tree?token={token}",
            timeout=5,
        )

        if not resp.ok:
            raise GuacamoleHttpError(
                f"Error getting response ({resp.status_code}): {resp.json()['message']}"
            )

        data = GuacamoleConnectionsAndGroupsResponse.model_validate(resp.json())
        return data

    def get_vm_to_shutdown(
        self,
        time_unused: timedelta = timedelta(minutes=30),
        skip_groups: list[str] | None = None,
        from_date: datetime | None = None,
        kill_no_connection: bool = False,
    ) -> list[str]:
        """
        Check all existing VM connections to see
        if some have been unused for more than `time_unused`

        Parameters
        ----------
        time_unused: timedelta
            timedelta representing the time a VM has been to be unused to be shutdown
        skip_groups: list[str]
            Group name to ignore. Default to "imagery"
        from_date: datetime
            Datetime from when to compare if VM have been unused

        Returns
        --------
        list[str]
            List of project names to shutdown
        """

        if skip_groups is None:
            skip_groups = ["imagery"]

        groups_and_connections = self.get_connections_and_groups()

        if len(groups_and_connections.child_connection_groups) <= 0:
            return []

        projects_to_shutdown: list[str] = []

        for group in groups_and_connections.child_connection_groups:
            if group.name in skip_groups:
                # Group should be skipped
                continue

            if len(group.child_connections) <= 0:
                # No connections in this group
                continue

            for connection in group.child_connections:
                if connection.active_connections > 0:
                    # There is currently someone connected
                    continue

                if kill_no_connection and connection.last_active is None:
                    # Nobody has been connected to this VM,
                    # but we want to kill it anyway
                    projects_to_shutdown.append(connection.name)

                if connection.last_active is None:
                    # Nobody has been connected to this VM
                    continue

                # Make sure the `now` and `connection.last_active` are on the same timezone
                if from_date is None:
                    from_date = datetime.now(connection.last_active.tzinfo)

                last_active_delta = connection.last_active + time_unused

                if from_date > last_active_delta:
                    projects_to_shutdown.append(connection.name)

        return projects_to_shutdown


def get_password_for_username(username: str, key: str) -> str:
    """Encrypt username with a key to use as a password."""
    return hmac.new(
        bytes(key, "utf-8"), bytes(username, "utf-8"), hashlib.sha256
    ).hexdigest()
