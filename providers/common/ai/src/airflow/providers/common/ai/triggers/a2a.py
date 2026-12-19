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
"""Deferrable waiting for an Agent2Agent task."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from typing import Any

from airflow.providers.common.ai.hooks.a2a import A2AHook
from airflow.triggers.base import BaseTrigger, TriggerEvent

PENDING_STATES = {"TASK_STATE_SUBMITTED", "TASK_STATE_WORKING"}


class A2ATrigger(BaseTrigger):
    """
    Poll a remote task. Results are fetched on the worker, outside the trigger event.

    :param a2a_conn_id: Airflow connection ID.
    :param remote_task_id: Agent-assigned task identifier.
    :param poll_interval: Seconds between polls.
    :param deadline: ISO 8601 deadline, preserved across triggerer restarts.
    :param cancel_on_timeout: Request remote cancellation when the deadline expires.
    """

    def __init__(
        self,
        *,
        a2a_conn_id: str,
        remote_task_id: str,
        poll_interval: float,
        deadline: str,
        cancel_on_timeout: bool,
    ) -> None:
        super().__init__()
        self.a2a_conn_id = a2a_conn_id
        self.remote_task_id = remote_task_id
        self.poll_interval = poll_interval
        self.deadline = deadline
        self.cancel_on_timeout = cancel_on_timeout

    def serialize(self) -> tuple[str, dict[str, Any]]:
        """Store only identifiers and polling settings."""
        return "airflow.providers.common.ai.triggers.a2a.A2ATrigger", {
            "a2a_conn_id": self.a2a_conn_id,
            "remote_task_id": self.remote_task_id,
            "poll_interval": self.poll_interval,
            "deadline": self.deadline,
            "cancel_on_timeout": self.cancel_on_timeout,
        }

    async def on_kill(self) -> None:
        """Attempt cancellation when the deferred task is killed."""
        hook = A2AHook(a2a_conn_id=self.a2a_conn_id)
        try:
            await asyncio.to_thread(hook.cancel_task, self.remote_task_id)
        except Exception:
            self.log.warning("Could not cancel remote A2A task", exc_info=True)

    async def _poll(self) -> str:
        hook = A2AHook(a2a_conn_id=self.a2a_conn_id)
        while True:
            task = await asyncio.to_thread(hook.get_task, self.remote_task_id, status_only=True)
            state = task["status"]["state"]
            if state not in PENDING_STATES:
                return state
            await asyncio.sleep(self.poll_interval)

    async def run(self) -> AsyncIterator[TriggerEvent]:
        """Wait until the task finishes or needs user intervention."""
        remaining = datetime.fromisoformat(self.deadline) - datetime.now(UTC)
        try:
            state = await asyncio.wait_for(self._poll(), timeout=remaining.total_seconds())
        except TimeoutError:
            if self.cancel_on_timeout:
                await self.on_kill()
            state = "timeout"
        yield TriggerEvent({"remote_task_id": self.remote_task_id, "state": state})
