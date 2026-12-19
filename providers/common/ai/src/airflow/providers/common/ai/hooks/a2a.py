# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
"""Agent2Agent 1.0 JSON-RPC client."""

from __future__ import annotations

from functools import cached_property
from typing import TYPE_CHECKING, Any
from uuid import uuid4

import httpx2

from airflow.providers.common.compat.sdk import BaseHook

if TYPE_CHECKING:
    from airflow.providers.common.compat.sdk import Connection


class A2AHook(BaseHook):
    """
    Discover and call a remote Agent2Agent agent.

    :param a2a_conn_id: Connection with the agent origin in Host and optional bearer token in Password.
    """

    def __init__(self, *, a2a_conn_id: str = "a2a_default") -> None:
        super().__init__()
        self.a2a_conn_id = a2a_conn_id
        self._interface: dict[str, Any] | None = None

    @cached_property
    def _connection(self) -> Connection:
        return self.get_connection(self.a2a_conn_id)

    @cached_property
    def _origin(self) -> httpx2.URL:
        origin = httpx2.URL(self._connection.host or "")
        if (
            origin.scheme not in {"http", "https"}
            or not origin.host
            or origin.path != "/"
            or origin.query
            or origin.fragment
            or origin.userinfo
        ):
            raise ValueError("Set Host to the A2A agent origin, including the scheme and no path")
        return origin

    def get_conn(self) -> httpx2.Client:
        """Create a client owned by the caller."""
        headers = {"A2A-Version": "1.0"}
        if self._connection.password:
            headers["Authorization"] = f"Bearer {self._connection.password}"
        return httpx2.Client(headers=headers, timeout=30, follow_redirects=False)

    def get_agent_card(self) -> dict[str, Any]:
        """Read the public Agent Card at the configured origin."""
        with self.get_conn() as client:
            response = client.get(self._origin.join("/.well-known/agent-card.json"))
            return response.raise_for_status().json()

    def get_interface(self) -> dict[str, Any]:
        """Discover the agent endpoint once per hook."""
        if self._interface is not None:
            return self._interface
        origin = self._origin
        for interface in self.get_agent_card().get("supportedInterfaces", []):
            if interface["protocolBinding"] != "JSONRPC" or interface["protocolVersion"] != "1.0":
                continue
            # Never forward connection credentials to a different origin advertised by the card.
            url = httpx2.URL(interface["url"])
            if (url.scheme, url.host, url.port) == (origin.scheme, origin.host, origin.port):
                self._interface = interface
                return interface
        raise ValueError("Agent Card has no same-origin A2A 1.0 JSON-RPC interface")

    def _call(self, method: str, **params: Any) -> dict[str, Any]:
        interface = self.get_interface()
        if "tenant" in interface:
            params["tenant"] = interface["tenant"]
        request = {"jsonrpc": "2.0", "id": str(uuid4()), "method": method, "params": params}
        with self.get_conn() as client:
            response = client.post(interface["url"], json=request).raise_for_status().json()
        if response.get("id") != request["id"] or response.get("jsonrpc") != "2.0":
            raise ValueError("Invalid A2A JSON-RPC response")
        if "error" in response:
            raise RuntimeError(f"A2A {method} failed with code {response['error']['code']}")
        return response["result"]

    def send_message(self, message: str, message_id: str) -> dict[str, Any]:
        """Submit a text message without waiting for a task to finish."""
        return self._call(
            "SendMessage",
            message={"role": "ROLE_USER", "messageId": message_id, "parts": [{"text": message}]},
            configuration={"returnImmediately": True},
        )

    def get_task(self, task_id: str, *, status_only: bool = False) -> dict[str, Any]:
        """Fetch the task, omitting message history when polling."""
        params = {"historyLength": 0} if status_only else {}
        task = self._call("GetTask", id=task_id, **params)
        if task["id"] != task_id:
            raise ValueError("Agent returned a different task ID")
        return task

    def cancel_task(self, task_id: str) -> dict[str, Any]:
        """Request cancellation of a remote task."""
        return self._call("CancelTask", id=task_id)
