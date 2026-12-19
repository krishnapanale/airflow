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
from __future__ import annotations

from unittest.mock import patch

import pytest
import time_machine

from airflow.providers.common.ai.triggers.a2a import A2ATrigger


@pytest.fixture
def hook():
    with patch("airflow.providers.common.ai.triggers.a2a.A2AHook", autospec=True) as factory:
        yield factory.return_value


def build_trigger(cancel=True):
    return A2ATrigger(
        a2a_conn_id="agent",
        remote_task_id="job",
        poll_interval=1,
        deadline="2030-01-01T00:00:00+00:00",
        cancel_on_timeout=cancel,
    )


@pytest.mark.asyncio
@patch("airflow.providers.common.ai.triggers.a2a.asyncio.sleep", autospec=True)
async def test_poll_after_restart(sleep, hook):
    path, kwargs = build_trigger().serialize()
    assert path == "airflow.providers.common.ai.triggers.a2a.A2ATrigger"
    assert set(kwargs) == {"a2a_conn_id", "remote_task_id", "poll_interval", "deadline", "cancel_on_timeout"}
    hook.get_task.side_effect = [
        {"status": {"state": state}} for state in ("TASK_STATE_SUBMITTED", "TASK_STATE_COMPLETED")
    ]
    with time_machine.travel("2026-01-01", tick=False):
        events = [event.payload async for event in A2ATrigger(**kwargs).run()]
    assert events == [{"state": "TASK_STATE_COMPLETED", "remote_task_id": "job"}]
    sleep.assert_awaited_once_with(1)
    hook.get_task.assert_called_with("job", status_only=True)


@pytest.mark.asyncio
@pytest.mark.parametrize("cancel", [True, False])
async def test_deadline(hook, cancel):
    with time_machine.travel("2031-01-01", tick=False):
        event = await anext(build_trigger(cancel).run())
    assert event.payload["state"] == "timeout"
    assert hook.cancel_task.call_count == int(cancel)
    hook.get_task.assert_not_called()


@pytest.mark.asyncio
async def test_kill_when_cancellation_unsupported(hook):
    hook.cancel_task.side_effect = RuntimeError
    await build_trigger().on_kill()
    hook.cancel_task.assert_called_once_with("job")
