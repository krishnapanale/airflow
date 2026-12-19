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
"""Run a remote Agent2Agent task."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from hashlib import sha256
from math import isfinite
from typing import TYPE_CHECKING, Any
from uuid import uuid4

from airflow.providers.common.ai.hooks.a2a import A2AHook
from airflow.providers.common.ai.triggers.a2a import PENDING_STATES, A2ATrigger
from airflow.providers.common.compat.sdk import BaseOperator

if TYPE_CHECKING:
    from airflow.providers.common.compat.sdk import Context


class A2AOperator(BaseOperator):
    """
    Send a message and defer while the remote agent works. Requires Airflow 3.3+.

    :param message: Text to send to the agent.
    :param a2a_conn_id: Airflow connection ID.
    :param remote_task_id: Resume a known task instead of sending a message.
    :param poll_interval: Seconds between status requests.
    :param wait_timeout: Maximum time to wait for the remote task per attempt.
    :param cancel_on_timeout: Request remote cancellation on wait timeout.
    """

    template_fields = ("message", "remote_task_id")

    def __init__(
        self,
        *,
        message: str,
        a2a_conn_id: str = "a2a_default",
        remote_task_id: str | None = None,
        poll_interval: float = 10,
        wait_timeout: timedelta = timedelta(hours=1),
        cancel_on_timeout: bool = True,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        if not isfinite(poll_interval) or poll_interval <= 0 or wait_timeout <= timedelta(0):
            raise ValueError("poll_interval and wait_timeout must be positive")
        self.message = message
        self.a2a_conn_id = a2a_conn_id
        self.remote_task_id = remote_task_id
        self.poll_interval = poll_interval
        self.wait_timeout = wait_timeout
        self.cancel_on_timeout = cancel_on_timeout

    def execute(self, context: Context) -> dict[str, Any]:
        store = context.get("task_state_store")
        if store is None:
            raise RuntimeError("A2AOperator requires the Airflow 3.3+ task state store")
        hook = A2AHook(a2a_conn_id=self.a2a_conn_id)
        fingerprint = sha256(f"{self.a2a_conn_id}\0{self.message}".encode()).hexdigest()
        key = f"a2a_{fingerprint}"
        recorded = store.get(key)
        if self.remote_task_id:
            task = hook.get_task(self.remote_task_id)
        elif isinstance(recorded, str):
            task = hook.get_task(recorded)
        elif recorded is not None:
            raise RuntimeError(
                "A2A submission outcome unknown. Check the agent and set remote_task_id to resume."
            )
        else:
            hook.get_interface()
            message_id = str(uuid4())
            # A lost SendMessage response need not be deduplicated by the agent.
            store.set(key, {"message_id": message_id})
            result = hook.send_message(self.message, message_id)
            if "message" in result:
                store.delete(key)
                return result["message"]
            task = result["task"]
            store.set(key, task["id"])

        state = task["status"]["state"]
        if state in PENDING_STATES:
            self.defer(
                trigger=A2ATrigger(
                    a2a_conn_id=self.a2a_conn_id,
                    remote_task_id=task["id"],
                    poll_interval=self.poll_interval,
                    deadline=(datetime.now(UTC) + self.wait_timeout).isoformat(),
                    cancel_on_timeout=self.cancel_on_timeout,
                ),
                method_name="execute_complete",
                kwargs={"remote_task_id": task["id"]},
            )
        self._check_state(state)
        return task

    @staticmethod
    def _check_state(state: str) -> None:
        if state == "timeout":
            raise TimeoutError("Timed out waiting for the remote A2A task")
        if state != "TASK_STATE_COMPLETED":
            raise RuntimeError(f"Remote A2A task did not complete: {state}")

    def execute_complete(
        self, context: Context, remote_task_id: str, event: dict[str, Any]
    ) -> dict[str, Any]:
        """Fetch messages and artifacts on the worker after deferral."""
        self._check_state(event["state"])
        task = A2AHook(a2a_conn_id=self.a2a_conn_id).get_task(remote_task_id)
        self._check_state(task["status"]["state"])
        return task
